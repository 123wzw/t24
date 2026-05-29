package middleware

import (
	"net/http"
	"sync"

	"github.com/juju/ratelimit"

	"gateway/config"
)

type RateLimiter struct {
	bucket *ratelimit.Bucket
	mu     sync.Mutex
}

func NewRateLimiter(cfg config.RateLimitConfig) *RateLimiter {
	bucket := ratelimit.NewBucketWithRate(cfg.Rate, cfg.Capacity)
	return &RateLimiter{
		bucket: bucket,
	}
}

func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !rl.bucket.WaitMaxDuration(1, 0) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":"rate limit exceeded","retry_after":1}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (rl *RateLimiter) Allow() bool {
	return rl.bucket.WaitMaxDuration(1, 0)
}

func (rl *RateLimiter) Wait() {
	rl.bucket.Wait(1)
}
