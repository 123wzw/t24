package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gateway/accesslog"
	"gateway/config"
	"gateway/middleware"
	"gateway/proxy"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
)

func main() {
	cfg := config.Default()

	jwtAuth := middleware.NewJWTAuth(cfg.JWT)
	grpcJWTAuth := middleware.NewGRPCJWTAuth(cfg.JWT.SecretKey, cfg.JWT.Issuer)
	rateLimiter := middleware.NewRateLimiter(cfg.RateLimit)
	accessLogger := accesslog.NewAccessLogMiddleware(cfg.AccessLog)
	defer accessLogger.Close()

	grpcProxy := proxy.NewGRPCReverseProxy(cfg.GRPCProxy, cfg.CircuitBreaker)
	defer grpcProxy.Close()

	grpcServer := grpc.NewServer(
		grpc.StreamInterceptor(grpcJWTAuth.StreamInterceptor()),
		grpc.UnknownServiceHandler(grpcProxy.UnknownServiceHandler()),
	)

	httpProxy := proxy.NewHTTPReverseProxy(cfg.HTTPProxy)

	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		cb := grpcProxy.CircuitBreaker()
		fmt.Fprintf(w, `{"status":"ok","circuit_breaker":"%s"}`, cb.GetState().String())
	})

	mux.Handle("/api/", http.StripPrefix("/api", httpProxy))

	h2cHandler := h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && r.Header.Get("Content-Type") == "application/grpc" {
			grpcServer.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	}), &http2.Server{})

	handler := accessLogger.Middleware(jwtAuth.Middleware(rateLimiter.Middleware(h2cHandler)))

	listener, err := net.Listen("tcp", cfg.Server.Addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", cfg.Server.Addr, err)
	}

	log.Printf("[Gateway] Starting API Gateway on %s", cfg.Server.Addr)
	log.Printf("[Gateway]   HTTP/1.1 REST: /api/* -> %s", cfg.HTTPProxy.BackendAddr)
	log.Printf("[Gateway]   HTTP/2 gRPC:  -> %s", cfg.GRPCProxy.BackendAddr)
	log.Printf("[Gateway]   Circuit breaker threshold: %v", cfg.CircuitBreaker.LatencyThreshold)
	log.Printf("[Gateway]   Rate limit: %.0f req/s, burst: %d", cfg.RateLimit.Rate, cfg.RateLimit.Capacity)

	srv := &http.Server{
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
		IdleTimeout:  cfg.Server.IdleTimeout,
	}

	go func() {
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit
	log.Printf("[Gateway] received signal %v, shutting down gracefully...", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("[Gateway] HTTP server shutdown error: %v", err)
	}

	grpcServer.GracefulStop()

	log.Println("[Gateway] shutdown complete")
}
