package proxy

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"gateway/config"
)

type HTTPReverseProxy struct {
	proxy   *httputil.ReverseProxy
	backend *url.URL
}

func NewHTTPReverseProxy(cfg config.HTTPProxyConfig) *HTTPReverseProxy {
	backend, err := url.Parse(cfg.BackendAddr)
	if err != nil {
		log.Fatalf("invalid http backend address: %v", err)
	}

	baseTransport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   100,
		MaxConnsPerHost:       200,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ForceAttemptHTTP2:     false,
		DisableKeepAlives:     false,
	}

	retryTransport := &retryableRoundTripper{
		base:      baseTransport,
		maxRetry:  2,
		backoffFn: func(attempt int) time.Duration { return time.Duration(attempt*attempt) * 50 * time.Millisecond },
	}

	proxy := httputil.NewSingleHostReverseProxy(backend)

	defaultDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		defaultDirector(req)
		req.Header.Set("X-Forwarded-Host", req.Host)
		req.Header.Set("X-Forwarded-Proto", "http")
		req.Header.Set("X-Real-IP", req.RemoteAddr)
	}

	proxy.Transport = retryTransport

	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("[HTTP Proxy] error proxying to %s: %v", backend.String(), err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		msg := "backend unavailable"
		if err != nil {
			msg = err.Error()
		}
		w.Write([]byte(`{"error":"` + msg + `"}`))
	}

	return &HTTPReverseProxy{
		proxy:   proxy,
		backend: backend,
	}
}

func (p *HTTPReverseProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.proxy.ServeHTTP(w, r)
}

type retryableRoundTripper struct {
	base      http.RoundTripper
	maxRetry  int
	backoffFn func(attempt int) time.Duration
}

func (rt *retryableRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil && req.GetBody == nil {
		return rt.base.RoundTrip(req)
	}

	var lastErr error
	for attempt := 0; attempt <= rt.maxRetry; attempt++ {
		if attempt > 0 {
			if !isIdempotentRequest(req) || !isRetryableError(lastErr) {
				break
			}

			backoff := rt.backoffFn(attempt)
			log.Printf("[HTTP Proxy] retry attempt %d for %s %s (backoff %v, lastErr: %v)",
				attempt, req.Method, req.URL.Path, backoff, lastErr)
			time.Sleep(backoff)

			if req.GetBody != nil {
				body, err := req.GetBody()
				if err != nil {
					return nil, err
				}
				req.Body = body
			}
		}

		resp, err := rt.base.RoundTrip(req)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable {
			if isIdempotentRequest(req) && attempt < rt.maxRetry {
				resp.Body.Close()
				lastErr = errors.New("upstream returned " + resp.Status)
				continue
			}
		}

		return resp, nil
	}

	return nil, lastErr
}

func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	msg := strings.ToLower(err.Error())
	retryableSignals := []string{
		"connection reset by peer",
		"broken pipe",
		"eof",
		"connection refused",
		"no such host",
		"i/o timeout",
		"tls handshake timeout",
		"connection timed out",
	}
	for _, sig := range retryableSignals {
		if strings.Contains(msg, sig) {
			return true
		}
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	return false
}

func isIdempotentRequest(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions,
		http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}
