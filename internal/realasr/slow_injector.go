package realasr

import (
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// SlowInjectionConfig 是实验用 Decode 可控降速配置。
type SlowInjectionConfig struct {
	Enabled      bool    `json:"enabled"`
	Multiplier   float64 `json:"multiplier"`     // 耗时倍率（如 3.0 表示拉长到 3 倍）
	ExtraDelayMs float64 `json:"extra_delay_ms"` // 每步 Decode 追加的固定毫秒
}

// Validate 校验降速参数。
func (c SlowInjectionConfig) Validate() error {
	if math.IsNaN(c.Multiplier) || math.IsInf(c.Multiplier, 0) {
		return errors.New("slow injection multiplier must be finite")
	}
	if math.IsNaN(c.ExtraDelayMs) || math.IsInf(c.ExtraDelayMs, 0) {
		return errors.New("slow injection extra_delay_ms must be finite")
	}
	if c.Multiplier < 0 || (c.Multiplier > 0 && c.Multiplier < 1.0) {
		return errors.New("slow injection multiplier must be 0 or >= 1.0")
	}
	if c.ExtraDelayMs < 0 || c.ExtraDelayMs > 60_000 {
		return errors.New("slow injection extra_delay_ms must be in [0, 60000]")
	}
	return nil
}

// SlowInjector 控制 Worker 运行时的动态 Decode 降速注入。
type SlowInjector struct {
	mu            sync.RWMutex
	cfg           SlowInjectionConfig
	injectedCount atomic.Uint64
}

// NewSlowInjector 创建默认关闭的降速注入器。
func NewSlowInjector() *SlowInjector {
	return &SlowInjector{}
}

// Set 更新当前降速配置。
func (s *SlowInjector) Set(cfg SlowInjectionConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()
	return nil
}

// Get 读取当前降速配置。
func (s *SlowInjector) Get() SlowInjectionConfig {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	return cfg
}

// InjectedCount 返回已注入降速的 Decode 次数。
func (s *SlowInjector) InjectedCount() uint64 {
	return s.injectedCount.Load()
}

// DelayFor 计算本次 Decode 应额外休眠的时长。
func (s *SlowInjector) DelayFor(actualDecode time.Duration) time.Duration {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	if !cfg.Enabled {
		return 0
	}
	var extra time.Duration
	if cfg.Multiplier > 1.0 && actualDecode > 0 {
		extra += time.Duration((cfg.Multiplier - 1.0) * float64(actualDecode))
	}
	if cfg.ExtraDelayMs > 0 {
		extra += time.Duration(cfg.ExtraDelayMs * float64(time.Millisecond))
	}
	return extra
}

type slowInjectionStatus struct {
	SlowInjectionConfig
	InjectedCount uint64 `json:"injected_count"`
}

// Handler 暴露 GET/POST /debug/slow 运行时开关降速。
func (s *SlowInjector) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/slow", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(slowInjectionStatus{
				SlowInjectionConfig: s.Get(),
				InjectedCount:       s.InjectedCount(),
			})
		case http.MethodPost:
			defer r.Body.Close()
			var cfg SlowInjectionConfig
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := s.Set(cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(slowInjectionStatus{
				SlowInjectionConfig: s.Get(),
				InjectedCount:       s.InjectedCount(),
			})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	return mux
}
