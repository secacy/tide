package wsclient

import (
	"math/rand/v2"
	"time"
)

// v2RecoveryState 由协调者独占；成功 ready 不重置整场统计或近期记录。
type v2RecoveryState struct {
	deadline     time.Time   // 当前断线固定截止点，成功接纳 ready 后清零。
	attempts     int         // 整场实际启动的恢复尝试数，成功后不清零。
	attemptTimes []time.Time // 仅滑动模式使用；按启动顺序保存，有效记录数至多 MaxAttempts。
	failures     int         // 当前一轮失败尝试数，决定下一次退避。
	lastErr      error       // 最近故障原因，预算耗尽时一并返回。
	backoffUntil time.Time   // 下一次恢复握手的退避截止时刻。
	backoffRand  *rand.Rand  // 仅 jitter 启用时创建；本 Run 协调者独占，恢复成功不重新播种。
}

func newV2RecoveryState(cfg *V2ResumeConfig) v2RecoveryState {
	if cfg == nil || !cfg.Jitter {
		return v2RecoveryState{}
	}
	seed := cfg.JitterSeed
	if seed == 0 {
		seed = rand.Uint64()
	}
	// 固定种子只复现调度序列，不用于会话身份或恢复凭据。
	return v2RecoveryState{
		backoffRand: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
}

// attemptAllowed 检查次数额度但不消耗；调用前须已确认 cfg 非 nil。
// now 保留单调时钟；滑动模式仅保留 (now-AttemptWindow, now] 内的记录。
func (s *v2RecoveryState) attemptAllowed(cfg *V2ResumeConfig, now time.Time) bool {
	if cfg.AttemptWindow == 0 {
		return s.attempts < cfg.MaxAttempts
	}
	times := s.attemptTimes
	expired := 0
	for expired < len(times) && now.Sub(times[expired]) >= cfg.AttemptWindow {
		expired++
	}
	if expired > 0 {
		remaining := copy(times, times[expired:])
		clear(times[remaining:]) // 清除尾部 time.Time 所含引用，复用已分配存储。
		s.attemptTimes = times[:remaining]
	}
	return len(s.attemptTimes) < cfg.MaxAttempts
}

// recordAttempt 在协调者确认额度后、启动恢复握手任务前调用一次。
func (s *v2RecoveryState) recordAttempt(cfg *V2ResumeConfig, now time.Time) {
	s.attempts++
	if cfg.AttemptWindow > 0 {
		s.attemptTimes = append(s.attemptTimes, now)
	}
}

// resetOnReady 在恢复连接接纳 ready 后清空本轮故障计数与窗口，保留整场统计与随机源。
func (s *v2RecoveryState) resetOnReady() {
	s.deadline = time.Time{}
	s.failures = 0
	s.lastErr = nil
}

// v2BackoffDelay 按当前轮失败次数增长基础间隔并封顶；failures 从 1 开始。
// 先比较再乘二避免 duration 溢出，下一档不依赖上一次随机结果。
func v2BackoffDelay(cfg V2ResumeConfig, failures int) time.Duration {
	delay := cfg.InitialBackoff
	for i := 1; i < failures && delay < cfg.MaxBackoff; i++ {
		if delay > cfg.MaxBackoff/2 {
			return cfg.MaxBackoff
		}
		delay *= 2
	}
	return min(delay, cfg.MaxBackoff)
}

// v2JitterDelay 对正基础间隔 base 做整数纳秒的 ±50% 均匀抽样。
// 调用前已校验 base+base/2 不溢出；sample(n) 必须返回 [0,n) 的整数。
// 只计算时长，不睡眠、不更改预算；不再截到基础上限，以保留均值 base。
func v2JitterDelay(base time.Duration, sample func(int64) int64) time.Duration {
	half := base / 2
	return base - half + time.Duration(sample(int64(2*half+1)))
}

// resumeAttemptAllowed 检查次数额度但不消耗；调用前须已确认 Resume 非 nil。
func (r *v2ClientRun) resumeAttemptAllowed(now time.Time) bool {
	return r.recovery.attemptAllowed(r.client.cfg.Resume, now)
}

// recordResumeAttempt 在协调者确认额度后、启动恢复握手任务前调用一次。
func (r *v2ClientRun) recordResumeAttempt(now time.Time) {
	r.recovery.recordAttempt(r.client.cfg.Resume, now)
}

// resumeBackoffDelay 计算当前轮 failures 次失败后的下一次等待；failures 从 1 开始。
// 关闭 jitter 时返回旧基础值，开启时由 Run 独占随机源抽样一次。
func (r *v2ClientRun) resumeBackoffDelay(failures int) time.Duration {
	cfg := *r.client.cfg.Resume
	base := v2BackoffDelay(cfg, failures)
	if !cfg.Jitter {
		return base
	}
	return v2JitterDelay(base, r.recovery.backoffRand.Int64N)
}
