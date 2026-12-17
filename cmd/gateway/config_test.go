package main

import (
	"context"
	"errors"
	"flag"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

// configOnlyWorker 仅供构造时校验配置；不允许测试依赖 Worker 网络连接。
// Gateway.New 不调用 RPC，因此无需提供可运行的 stream。
type configOnlyWorker struct{ asrv1.ASRServiceClient }

// TestParseGatewayConfigValues 验证两种赋值形式、开关、int64 边界和原消息上限。
// 多次解析使用独立 FlagSet，前一次显式配置不能污染后一次默认值。
func TestParseGatewayConfigValues(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		budget int64
	}{
		{"enabled_equals", []string{"-max-pending-audio-bytes=32000"}, 32000},
		{"default_after_enabled", nil, 0},
		{"explicit_disabled", []string{"-max-pending-audio-bytes=0"}, 0},
		{"enabled_separate", []string{"-max-pending-audio-bytes", "64000"}, 64000},
		{"small_positive", []string{"-max-pending-audio-bytes=1"}, 1},
		{"maximum_int64", []string{"-max-pending-audio-bytes=9223372036854775807"}, math.MaxInt64},
		{"negative_deferred_to_gateway", []string{"-max-pending-audio-bytes=-1"}, -1},
		{"minimum_int64", []string{"-max-pending-audio-bytes=-9223372036854775808"}, math.MinInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseGatewayConfig(tc.args)
			if err != nil {
				t.Fatal(err)
			}
			want := gatewayConfig{WorkerAddrs: []string{"localhost:50051"}, WorkerStrategy: workerStrategyRoundRobin, Gateway: gateway.Config{MaxMessageBytes: 1024 * 1024, MaxPendingAudioBytes: tc.budget, V2: &gateway.V2Config{}}}
			if !reflect.DeepEqual(cfg, want) {
				t.Fatalf("config=%+v, want %+v", cfg, want)
			}
			// 解析成功只表示语法合法，负数仍由构造边界拒绝。
			pool, err := workerpool.NewRoundRobin([]workerpool.Worker{{ID: "config-test", Client: &configOnlyWorker{}}})
			if err != nil {
				t.Fatal(err)
			}
			g, err := gateway.New(context.Background(), pool, cfg.Gateway)
			if tc.budget < 0 {
				if g != nil || err == nil || !strings.Contains(err.Error(), "max pending audio bytes") {
					t.Fatalf("negative budget not rejected by Gateway: gateway=%v err=%v", g, err)
				}
			} else if g == nil || err != nil {
				t.Fatalf("valid configuration rejected: %v", err)
			}
		})
	}
}

// TestParseGatewayConfigInvalidArguments 防止拼错参数、溢出和额外位置参数被静默忽略。
func TestParseGatewayConfigInvalidArguments(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"not_integer", []string{"-max-pending-audio-bytes=one"}},
		{"empty_value", []string{"-max-pending-audio-bytes="}},
		{"missing_value", []string{"-max-pending-audio-bytes"}},
		{"positive_overflow", []string{"-max-pending-audio-bytes=9223372036854775808"}},
		{"negative_overflow", []string{"-max-pending-audio-bytes=-9223372036854775809"}},
		{"unknown_flag", []string{"-max-pending-audio-byte=32000"}},
		{"positional", []string{"32000"}},
		{"positional_after_option", []string{"-max-pending-audio-bytes=32000", "extra"}},
		{"positional_before_option", []string{"extra", "-max-pending-audio-bytes=32000"}},
		{"positional_after_terminator", []string{"--", "extra"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseGatewayConfig(tc.args)
			if err == nil || errors.Is(err, flag.ErrHelp) {
				t.Fatalf("expected argument error, got %v", err)
			}
			if !reflect.DeepEqual(cfg, gatewayConfig{}) {
				t.Fatalf("invalid arguments returned usable partial config: %+v", cfg)
			}
		})
	}
}

// TestParseGatewayConfigHelp 保留帮助信号，供 main 将帮助作为正常退出处理。
func TestParseGatewayConfigHelp(t *testing.T) {
	for _, arg := range []string{"-h", "-help"} {
		t.Run(arg, func(t *testing.T) {
			_, err := parseGatewayConfig([]string{arg})
			if !errors.Is(err, flag.ErrHelp) {
				t.Fatalf("help error=%v, want flag.ErrHelp", err)
			}
		})
	}
}

func TestGatewayFailoverRequiresExplicitCompatibleConfiguration(t *testing.T) {
	good := []string{"-enable-v2", "-enable-worker-failover", "-replay-profile=" + strings.Repeat("a", 64), "-replay-segment-bytes=640000", "-replay-max-audio-bytes=19200000"}
	c, e := parseGatewayConfig(good)
	if e != nil || c.Failover == nil || c.WorkerCapacity != 2 {
		t.Fatal(c, e)
	}
	for _, extra := range [][]string{{"-enable-v2=false"}, {"-worker-capacity=0"}, {"-replay-profile=x"}, {"-replay-segment-bytes=3"}, {"-replay-max-audio-bytes=2"}, {"-max-pending-audio-bytes=1"}} {
		args := append(append([]string{}, good...), extra...)
		if _, e := parseGatewayConfig(args); e == nil {
			t.Fatal(args)
		}
	}
	if _, e := parseGatewayConfig([]string{"-replay-profile=" + strings.Repeat("a", 64)}); e == nil {
		t.Fatal("replay flags silently ignored")
	}

	// 验证 M1 新增的 swrr / p2c_ewma / fullscan_ewma 策略与参数。
	for _, strategy := range []string{"swrr", "p2c_ewma", "fullscan_ewma"} {
		args := append(append([]string{}, good...), "-worker-strategy="+strategy, "-adaptive-seed=7", "-slow-abs-threshold-ms=130", "-replay-fence-interval=250ms")
		cfg, err := parseGatewayConfig(args)
		if err != nil {
			t.Fatalf("strategy %s rejected: %v", strategy, err)
		}
		if string(cfg.Adaptive.Strategy) != strategy || cfg.Adaptive.Seed != 7 || cfg.Adaptive.AbsThresholdMs != 130 || cfg.Failover.FenceInterval.Milliseconds() != 250 {
			t.Fatalf("unexpected adaptive config for %s: %+v %+v", strategy, cfg.Adaptive, cfg.Failover)
		}
		// 非 failover 模式下必须拒绝这些策略。
		if _, err := parseGatewayConfig([]string{"-worker-strategy=" + strategy}); err == nil {
			t.Fatalf("strategy %s accepted without failover", strategy)
		}
	}
}
