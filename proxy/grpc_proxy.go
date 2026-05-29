package proxy

import (
	"io"
	"log"
	"sync"
	"time"

	"gateway/circuitbreaker"
	"gateway/config"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type rawFrame struct {
	data []byte
}

type transparentCodec struct{}

func (transparentCodec) Marshal(v interface{}) ([]byte, error) {
	return v.(*rawFrame).data, nil
}

func (transparentCodec) Unmarshal(data []byte, v interface{}) error {
	v.(*rawFrame).data = data
	return nil
}

func (transparentCodec) Name() string {
	return "proto"
}

func init() {
	encoding.RegisterCodec(transparentCodec{})
}

type GRPCReverseProxy struct {
	backendAddr string
	clientConn  *grpc.ClientConn
	cb          *circuitbreaker.HalfOpenCircuitBreaker
}

func NewGRPCReverseProxy(cfg config.GRPCProxyConfig, cbCfg config.CircuitBreakerConfig) *GRPCReverseProxy {
	conn, err := grpc.Dial(
		cfg.BackendAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(transparentCodec{})),
	)
	if err != nil {
		log.Fatalf("failed to connect to gRPC backend %s: %v", cfg.BackendAddr, err)
	}

	cb := circuitbreaker.NewHalfOpenCircuitBreaker(cbCfg)

	log.Printf("[gRPC Proxy] connected to backend: %s", cfg.BackendAddr)

	return &GRPCReverseProxy{
		backendAddr: cfg.BackendAddr,
		clientConn:  conn,
		cb:          cb,
	}
}

func (p *GRPCReverseProxy) Close() error {
	if p.clientConn != nil {
		return p.clientConn.Close()
	}
	return nil
}

func (p *GRPCReverseProxy) CircuitBreaker() *circuitbreaker.HalfOpenCircuitBreaker {
	return p.cb
}

func (p *GRPCReverseProxy) UnknownServiceHandler() grpc.StreamHandler {
	return func(srv interface{}, stream grpc.ServerStream) error {
		method, ok := grpc.MethodFromServerStream(stream)
		if !ok {
			return status.Errorf(codes.Internal, "failed to get method from stream")
		}
		return p.proxyStream(stream, method)
	}
}

func (p *GRPCReverseProxy) proxyStream(stream grpc.ServerStream, method string) error {
	if p.cb.IsOpen() {
		return status.Errorf(codes.Unavailable,
			"circuit breaker OPEN for %s: backend latency exceeds %v",
			method, p.cb.LatencyThreshold())
	}

	md, ok := metadata.FromIncomingContext(stream.Context())
	if !ok {
		md = metadata.New(nil)
	}

	propagateMD := metadata.New(nil)
	for _, key := range []string{"authorization", "x-jwt-claims", "grpcgateway-authorization"} {
		if values := md.Get(key); len(values) > 0 {
			propagateMD.Set(key, values...)
		}
	}

	outCtx := metadata.NewOutgoingContext(stream.Context(), propagateMD)

	ctx := stream.Context()
	desc := &grpc.StreamDesc{
		ServerStreams: true,
		ClientStreams: true,
	}

	start := time.Now()
	clientStream, err := p.clientConn.NewStream(outCtx, desc, method)
	dialLatency := time.Since(start)

	if err != nil {
		p.cb.RecordFailure(method, dialLatency)
		log.Printf("[gRPC Proxy] stream creation failed for %s: %v (latency: %v)", method, err, dialLatency)
		return status.Errorf(codes.Unavailable, "backend unavailable: %v", err)
	}

	p.cb.RecordSuccess(method, dialLatency)

	var wg sync.WaitGroup
	var once sync.Once
	firstErr := error(nil)

	done := make(chan struct{})

	setError := func(err error) {
		once.Do(func() {
			firstErr = err
		})
	}

	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := p.forwardUpstream(stream, clientStream, method); err != nil {
			setError(err)
		}
		clientStream.CloseSend()
	}()

	go func() {
		defer wg.Done()
		if err := p.forwardDownstream(clientStream, stream, method); err != nil {
			setError(err)
		}
	}()

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		setError(ctx.Err())
	}

	if firstErr != nil && firstErr != io.EOF {
		return firstErr
	}
	return nil
}

func (p *GRPCReverseProxy) forwardUpstream(src grpc.ServerStream, dst grpc.ClientStream, method string) error {
	for {
		frame := &rawFrame{}
		start := time.Now()
		if err := src.RecvMsg(frame); err != nil {
			if err == io.EOF {
				return nil
			}
			p.cb.RecordFailure(method, time.Since(start))
			return err
		}

		latency := time.Since(start)
		p.cb.RecordSuccess(method, latency)

		if p.cb.ShouldBreak(method, latency) {
			log.Printf("[gRPC Proxy] HALF-CONNECTION BREAK: upstream %s sliding-window P99 latency exceeded threshold %v",
				method, p.cb.LatencyThreshold())
			return status.Errorf(codes.Unavailable,
				"circuit breaker: upstream sliding-window latency exceeds threshold %v", p.cb.LatencyThreshold())
		}

		start = time.Now()
		if err := dst.SendMsg(frame); err != nil {
			p.cb.RecordFailure(method, time.Since(start))
			return err
		}
		p.cb.RecordSuccess(method, time.Since(start))
	}
}

func (p *GRPCReverseProxy) forwardDownstream(src grpc.ClientStream, dst grpc.ServerStream, method string) error {
	for {
		frame := &rawFrame{}
		start := time.Now()
		if err := src.RecvMsg(frame); err != nil {
			if err == io.EOF {
				return nil
			}
			p.cb.RecordFailure(method, time.Since(start))
			return err
		}

		latency := time.Since(start)
		p.cb.RecordSuccess(method, latency)

		if p.cb.ShouldBreak(method, latency) {
			log.Printf("[gRPC Proxy] HALF-CONNECTION BREAK: downstream %s sliding-window P99 latency exceeded threshold %v",
				method, p.cb.LatencyThreshold())
			return status.Errorf(codes.Unavailable,
				"circuit breaker: downstream sliding-window latency exceeds threshold %v", p.cb.LatencyThreshold())
		}

		start = time.Now()
		if err := dst.SendMsg(frame); err != nil {
			p.cb.RecordFailure(method, time.Since(start))
			return err
		}
		p.cb.RecordSuccess(method, time.Since(start))
	}
}
