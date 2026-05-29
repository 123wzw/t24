package accesslog

import (
	"fmt"
	"math/rand"
	"net/http"
	"time"

	"gateway/config"
)

type AccessLogMiddleware struct {
	sampleRate float64
	writer     *DailyFileWriter
	rng        *rand.Rand
}

func NewAccessLogMiddleware(cfg config.AccessLogConfig) *AccessLogMiddleware {
	if !cfg.Enabled {
		return &AccessLogMiddleware{
			sampleRate: 0,
			writer:     nil,
			rng:        nil,
		}
	}

	writer := NewDailyFileWriter(cfg.LogDir, "access", cfg.BufferSize)

	sampleRate := cfg.SampleRate
	if sampleRate <= 0 {
		sampleRate = 1.0
	}
	if sampleRate > 1.0 {
		sampleRate = 1.0
	}

	return &AccessLogMiddleware{
		sampleRate: sampleRate,
		writer:     writer,
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (m *AccessLogMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.writer == nil || m.sampleRate <= 0 {
			next.ServeHTTP(w, r)
			return
		}

		shouldSample := m.rng.Float64() < m.sampleRate

		if !shouldSample {
			next.ServeHTTP(w, r)
			return
		}

		bodySize := r.ContentLength
		if bodySize < 0 {
			bodySize = 0
		}

		sw := &statusWriter{ResponseWriter: w, statusCode: http.StatusOK}

		start := time.Now()
		next.ServeHTTP(sw, r)
		elapsed := time.Since(start)

		m.writeLog(r, bodySize, sw.statusCode, elapsed)
	})
}

func (m *AccessLogMiddleware) writeLog(r *http.Request, bodySize int64, statusCode int, elapsed time.Duration) {
	userAgent := r.Header.Get("User-Agent")
	if userAgent == "" {
		userAgent = "-"
	}

	ts := time.Now().Format("2006-01-02T15:04:05.000Z07:00")
	line := fmt.Sprintf(
		"%s | %s %s | status=%d | duration=%v | body_size=%d | user_agent=%q | remote=%s\n",
		ts,
		r.Method,
		r.URL.Path,
		statusCode,
		elapsed.Round(time.Microsecond),
		bodySize,
		userAgent,
		r.RemoteAddr,
	)

	m.writer.Write([]byte(line))
}

func (m *AccessLogMiddleware) Close() error {
	if m.writer != nil {
		return m.writer.Close()
	}
	return nil
}

type statusWriter struct {
	http.ResponseWriter
	statusCode int
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.statusCode = code
	sw.ResponseWriter.WriteHeader(code)
}
