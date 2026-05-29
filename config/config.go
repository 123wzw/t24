package config

import (
	"time"
)

type Config struct {
	Server        ServerConfig        `json:"server"`
	JWT           JWTConfig           `json:"jwt"`
	RateLimit     RateLimitConfig     `json:"rate_limit"`
	HTTPProxy     HTTPProxyConfig     `json:"http_proxy"`
	GRPCProxy     GRPCProxyConfig     `json:"grpc_proxy"`
	CircuitBreaker CircuitBreakerConfig `json:"circuit_breaker"`
	AccessLog     AccessLogConfig     `json:"access_log"`
}

type ServerConfig struct {
	Addr         string `json:"addr"`
	ReadTimeout  time.Duration `json:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout"`
	IdleTimeout  time.Duration `json:"idle_timeout"`
}

type JWTConfig struct {
	SecretKey string `json:"secret_key"`
	Issuer    string `json:"issuer"`
}

type RateLimitConfig struct {
	Rate     float64 `json:"rate"`
	Capacity int64   `json:"capacity"`
}

type HTTPProxyConfig struct {
	BackendAddr string `json:"backend_addr"`
}

type GRPCProxyConfig struct {
	BackendAddr string `json:"backend_addr"`
}

type CircuitBreakerConfig struct {
	LatencyThreshold         time.Duration `json:"latency_threshold"`
	WindowDuration           time.Duration `json:"window_duration"`
	HalfOpenMaxProbe         int           `json:"half_open_max_probe"`
	CooldownDuration         time.Duration `json:"cooldown_duration"`
	MinSamples               int           `json:"min_samples"`
	Percentile               float64       `json:"percentile"`
	MaxWindowSamples         int           `json:"max_window_samples"`
	ConsecutiveSlowThreshold int64         `json:"consecutive_slow_threshold"`
}

type AccessLogConfig struct {
	Enabled      bool    `json:"enabled"`
	SampleRate   float64 `json:"sample_rate"`
	LogDir       string  `json:"log_dir"`
	BufferSize   int     `json:"buffer_size"`
}

func Default() *Config {
	return &Config{
		Server: ServerConfig{
			Addr:         ":8080",
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  120 * time.Second,
		},
		JWT: JWTConfig{
			SecretKey: "change-me-in-production",
			Issuer:    "api-gateway",
		},
		RateLimit: RateLimitConfig{
			Rate:     1000,
			Capacity: 2000,
		},
		HTTPProxy: HTTPProxyConfig{
			BackendAddr: "http://127.0.0.1:3000",
		},
		GRPCProxy: GRPCProxyConfig{
			BackendAddr: "127.0.0.1:50051",
		},
		CircuitBreaker: CircuitBreakerConfig{
			LatencyThreshold:         100 * time.Millisecond,
			WindowDuration:           10 * time.Second,
			HalfOpenMaxProbe:         3,
			CooldownDuration:         5 * time.Second,
			MinSamples:               10,
			Percentile:               0.99,
			MaxWindowSamples:         1000,
			ConsecutiveSlowThreshold: 5,
		},
		AccessLog: AccessLogConfig{
			Enabled:    true,
			SampleRate: 0.1,
			LogDir:     "./logs",
			BufferSize: 4096,
		},
	}
}
