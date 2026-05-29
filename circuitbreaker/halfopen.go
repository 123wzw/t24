package circuitbreaker

import (
	"container/list"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gateway/config"
)

type State int32

const (
	StateClosed   State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}

type latencySample struct {
	latency   time.Duration
	timestamp time.Time
	failed    bool
}

type slidingWindow struct {
	samples    *list.List
	windowSize time.Duration
	maxSamples int
}

func newSlidingWindow(windowSize time.Duration, maxSamples int) *slidingWindow {
	return &slidingWindow{
		samples:    list.New(),
		windowSize: windowSize,
		maxSamples: maxSamples,
	}
}

func (w *slidingWindow) add(latency time.Duration, failed bool) {
	now := time.Now()
	w.samples.PushBack(&latencySample{
		latency:   latency,
		timestamp: now,
		failed:    failed,
	})
	w.evict(now)
	for w.samples.Len() > w.maxSamples {
		w.samples.Remove(w.samples.Front())
	}
}

func (w *slidingWindow) evict(now time.Time) {
	cutoff := now.Add(-w.windowSize)
	for e := w.samples.Front(); e != nil; {
		next := e.Next()
		if s := e.Value.(*latencySample); s.timestamp.Before(cutoff) {
			w.samples.Remove(e)
		}
		e = next
	}
}

func (w *slidingWindow) stats() windowStats {
	now := time.Now()
	w.evict(now)

	var latencies []time.Duration
	var failCount, successCount int

	for e := w.samples.Front(); e != nil; e = e.Next() {
		s := e.Value.(*latencySample)
		if s.failed {
			failCount++
		} else {
			successCount++
			latencies = append(latencies, s.latency)
		}
	}

	total := failCount + successCount
	stats := windowStats{
		total:        total,
		failCount:    failCount,
		successCount: successCount,
	}

	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		stats.p50 = latencies[len(latencies)/2]
		stats.p90 = latencies[int(float64(len(latencies))*0.90)]
		stats.p99 = latencies[int(float64(len(latencies))*0.99)]
		stats.maxLatency = latencies[len(latencies)-1]

		var totalDur time.Duration
		for _, l := range latencies {
			totalDur += l
		}
		stats.avgLatency = totalDur / time.Duration(len(latencies))
	}

	return stats
}

func (w *slidingWindow) reset() {
	w.samples.Init()
}

type windowStats struct {
	total        int
	failCount    int
	successCount int
	avgLatency   time.Duration
	p50          time.Duration
	p90          time.Duration
	p99          time.Duration
	maxLatency   time.Duration
}

type HalfOpenCircuitBreaker struct {
	state            atomic.Int32
	latencyThreshold time.Duration
	windowDuration   time.Duration
	halfOpenMaxProbe int
	cooldownDuration time.Duration
	minSamples       int
	percentile       float64

	mu              sync.RWMutex
	windows         map[string]*slidingWindow
	globalWindow    *slidingWindow
	openedAt        atomic.Int64
	halfOpenProbes  atomic.Int64
	consecutiveSlow atomic.Int64
	slowThreshold   int64
}

func NewHalfOpenCircuitBreaker(cfg config.CircuitBreakerConfig) *HalfOpenCircuitBreaker {
	cb := &HalfOpenCircuitBreaker{
		latencyThreshold: cfg.LatencyThreshold,
		windowDuration:   cfg.WindowDuration,
		halfOpenMaxProbe: cfg.HalfOpenMaxProbe,
		cooldownDuration: cfg.CooldownDuration,
		minSamples:       cfg.MinSamples,
		percentile:       cfg.Percentile,
		windows:          make(map[string]*slidingWindow),
		globalWindow:     newSlidingWindow(cfg.WindowDuration, cfg.MaxWindowSamples),
		slowThreshold:    cfg.ConsecutiveSlowThreshold,
	}
	cb.state.Store(int32(StateClosed))
	cb.openedAt.Store(0)
	cb.halfOpenProbes.Store(0)
	cb.consecutiveSlow.Store(0)
	return cb
}

func (cb *HalfOpenCircuitBreaker) RecordSuccess(method string, latency time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.globalWindow.add(latency, false)

	w, ok := cb.windows[method]
	if !ok {
		w = newSlidingWindow(cb.windowDuration, cb.maxSamplesForMethod())
		cb.windows[method] = w
	}
	w.add(latency, false)

	if latency > cb.latencyThreshold {
		cb.consecutiveSlow.Add(1)
	} else {
		cb.consecutiveSlow.Store(0)
	}

	currentState := State(cb.state.Load())
	if currentState == StateHalfOpen {
		cb.halfOpenProbes.Add(1)
		if cb.halfOpenProbes.Load() >= int64(cb.halfOpenMaxProbe) {
			cb.transitionTo(StateClosed)
			log.Printf("[CircuitBreaker] HALF-OPEN -> CLOSED: probe requests succeeded")
		}
	}
}

func (cb *HalfOpenCircuitBreaker) RecordFailure(method string, latency time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.globalWindow.add(latency, true)

	w, ok := cb.windows[method]
	if !ok {
		w = newSlidingWindow(cb.windowDuration, cb.maxSamplesForMethod())
		cb.windows[method] = w
	}
	w.add(latency, true)

	cb.consecutiveSlow.Add(1)

	currentState := State(cb.state.Load())
	if currentState == StateHalfOpen {
		cb.transitionTo(StateOpen)
		log.Printf("[CircuitBreaker] HALF-OPEN -> OPEN: probe request failed")
	}
}

func (cb *HalfOpenCircuitBreaker) ShouldBreak(method string, latency time.Duration) bool {
	if latency <= cb.latencyThreshold {
		return false
	}

	cb.mu.RLock()
	w, ok := cb.windows[method]
	cb.mu.RUnlock()

	if !ok {
		return false
	}

	stats := w.stats()

	if stats.total < cb.minSamples {
		return false
	}

	thresholdLatency := cb.percentileLatency(stats)
	if thresholdLatency > cb.latencyThreshold {
		currentState := State(cb.state.Load())

		if currentState == StateClosed {
			cb.mu.Lock()
			if State(cb.state.Load()) == StateClosed {
				cb.transitionTo(StateOpen)
				log.Printf("[CircuitBreaker] CLOSED -> OPEN: P%.0f latency %v exceeded threshold %v for method %s (samples=%d, failures=%d)",
					cb.percentile*100, thresholdLatency, cb.latencyThreshold, method, stats.total, stats.failCount)
			}
			cb.mu.Unlock()
		}

		return true
	}

	consecutive := cb.consecutiveSlow.Load()
	if consecutive >= cb.slowThreshold && cb.slowThreshold > 0 {
		currentState := State(cb.state.Load())
		if currentState == StateClosed {
			cb.mu.Lock()
			if State(cb.state.Load()) == StateClosed {
				cb.transitionTo(StateOpen)
				log.Printf("[CircuitBreaker] CLOSED -> OPEN: %d consecutive slow packets for method %s",
					consecutive, method)
			}
			cb.mu.Unlock()
		}
		return true
	}

	return false
}

func (cb *HalfOpenCircuitBreaker) IsOpen() bool {
	currentState := State(cb.state.Load())

	switch currentState {
	case StateClosed:
		return false
	case StateOpen:
		if cb.shouldTransitionToHalfOpen() {
			cb.mu.Lock()
			if State(cb.state.Load()) == StateOpen {
				cb.transitionTo(StateHalfOpen)
				log.Printf("[CircuitBreaker] OPEN -> HALF-OPEN: cooldown period elapsed, allowing probe requests")
			}
			cb.mu.Unlock()
			return false
		}
		return true
	case StateHalfOpen:
		return false
	default:
		return false
	}
}

func (cb *HalfOpenCircuitBreaker) GetState() State {
	return State(cb.state.Load())
}

func (cb *HalfOpenCircuitBreaker) LatencyThreshold() time.Duration {
	return cb.latencyThreshold
}

func (cb *HalfOpenCircuitBreaker) GetStats(method string) windowStats {
	cb.mu.RLock()
	w, ok := cb.windows[method]
	cb.mu.RUnlock()
	if !ok {
		return windowStats{}
	}
	return w.stats()
}

func (cb *HalfOpenCircuitBreaker) percentileLatency(stats windowStats) time.Duration {
	switch {
	case cb.percentile <= 0.50:
		return stats.p50
	case cb.percentile <= 0.90:
		return stats.p90
	default:
		return stats.p99
	}
}

func (cb *HalfOpenCircuitBreaker) maxSamplesForMethod() int {
	return cb.minSamples * 3
}

func (cb *HalfOpenCircuitBreaker) shouldTransitionToHalfOpen() bool {
	openedAt := time.Unix(0, cb.openedAt.Load())
	return time.Since(openedAt) >= cb.cooldownDuration
}

func (cb *HalfOpenCircuitBreaker) transitionTo(newState State) {
	cb.state.Store(int32(newState))
	if newState == StateOpen {
		cb.openedAt.Store(time.Now().UnixNano())
		cb.halfOpenProbes.Store(0)
	}
	if newState == StateClosed {
		cb.halfOpenProbes.Store(0)
		cb.consecutiveSlow.Store(0)
		cb.mu.Lock()
		cb.globalWindow.reset()
		cb.windows = make(map[string]*slidingWindow)
		cb.mu.Unlock()
	}
	if newState == StateHalfOpen {
		cb.halfOpenProbes.Store(0)
		cb.consecutiveSlow.Store(0)
	}
}
