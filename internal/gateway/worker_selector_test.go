package gateway

import (
	"context"
	"testing"

	"github.com/secacy/tide-artisan/internal/workerpool"
)

// constructorOnly 类型的 Pick 一旦被调用就失败，用于验证构造校验没有消耗选择。
type constructorOnlyValue struct{}

func (constructorOnlyValue) Pick() workerpool.Worker { panic("constructor must not select") }

type constructorOnlyFunc func() workerpool.Worker

func (f constructorOnlyFunc) Pick() workerpool.Worker { return f() }

type constructorOnlyMap map[string]int

func (constructorOnlyMap) Pick() workerpool.Worker { panic("constructor must not select") }

type constructorOnlySlice []int

func (constructorOnlySlice) Pick() workerpool.Worker { panic("constructor must not select") }

type constructorOnlyChan chan int

func (constructorOnlyChan) Pick() workerpool.Worker { panic("constructor must not select") }

// TestGatewaySelectorNilContract 从公开 New 入口检查 nil 动态值及非指针实现，不直接测试反射分支。
func TestGatewaySelectorNilContract(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selector WorkerSelector
		invalid  bool
	}{
		{"nil_interface", nil, true},
		{"nil_round_robin", (*workerpool.RoundRobin)(nil), true},
		{"nil_weighted_round_robin", (*workerpool.WeightedRoundRobin)(nil), true},
		{"nil_custom_pointer", (*constructorOnlyValue)(nil), true},
		{"nil_func", constructorOnlyFunc(nil), true},
		{"nil_map", constructorOnlyMap(nil), true},
		{"nil_slice", constructorOnlySlice(nil), true},
		{"nil_chan", constructorOnlyChan(nil), true},
		{"value", constructorOnlyValue{}, false},
		{"pointer", &constructorOnlyValue{}, false},
		{"func", constructorOnlyFunc(func() workerpool.Worker { panic("constructor must not select") }), false},
		{"empty_map", constructorOnlyMap{}, false},
		{"empty_slice", constructorOnlySlice{}, false},
		{"chan", make(constructorOnlyChan), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := New(context.Background(), tc.selector, Config{})
			if tc.invalid {
				if err == nil || g != nil {
					t.Fatalf("nil selector accepted: gateway=%v err=%v", g, err)
				}
			} else if err != nil || g == nil {
				t.Fatalf("non-nil selector rejected: gateway=%v err=%v", g, err)
			}
		})
	}
}
