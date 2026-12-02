package mockasr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/audio"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config 描述 Mock ASR Worker 的行为。
//
// Mock Worker 不真正执行 ASR 推理，而是根据收到的音频时长，按固定规则返回可预测的 partial/final 结果。
type Config struct {
	PartialEvery          time.Duration // 每收到多长时间的音频后返回一次 partial result
	ResponseDelay         time.Duration // 模拟 ASR 推理延迟，设置为 0 表示立即返回
	PartialTexts          []string      // Mock Worker 依次返回的 partial 文本
	FinalText             string        // 客户端发送完音频后返回的最终结果
	ProcessingDelay       time.Duration // 模拟每个有效音频块的串行处理耗时。固定音频块大小时，该值决定模拟的音频处理速度。
	StallAfterChunks      int           // 指定每条 stream 处理多少个有效音频块后停止读取。前 N 块正常处理并发送相应 partial，随后不再调用 Recv，只等待 RPC context 取消。
	PauseAfterChunks      int           // 指定处理多少个有效音频块后暂停一次。大于 0 且 PauseDuration 大于 0 时启用；每条 stream 独立计数
	PauseDuration         time.Duration // 一次暂停的持续时间。暂停期间不读取下一块音频，仍响应 RPC context 取消。小于等于 0 时关闭暂停注入
	ProcessingConcurrency int           // 限制同一 Worker 同时处理的音频块数量; 0 关闭共享限制，正值启用，负值属于无效配置
	EnableReplay          bool          // 是否启用方向 4 兼容的 Replay 协议模式（ReplayStart/Ready/Fence/Timing）
	ReplayProfile         string        // Replay 模式下的配置指纹，留空则使用默认标识
	SegmentBytes          uint64        // Replay 模式下的分段字节数，0 使用默认 640000B (20s)
	MaxAudioBytes         uint64        // Replay 模式下的单会话最大音频字节数，0 使用默认 19200000B (600s)
	EmitInputAnchors      bool          // 非 Replay 模式下是否附带 InputAnchor 并持续按周期输出 partial（供压测延迟统计）
}

// Worker 实现 ASRWorker gRPC 服务。
type Worker struct {
	asrv1.UnimplementedASRServiceServer

	cfg             Config
	slots           *processingSlots // 由本 Worker 的所有会话共享；nil 表示关闭共享处理限制
	activeStreams   atomic.Int64
	totalStreams    atomic.Uint64
	chunksProcessed atomic.Uint64
	fencesProcessed atomic.Uint64
	procHist        latencyHistogram
}

// New 创建 Mock ASR Worker，并初始化实例共享的处理名额。
func New(cfg Config) (*Worker, error) {
	var (
		slots *processingSlots
		err   error
	)

	if cfg.ProcessingConcurrency < 0 {
		return nil, status.Error(codes.InvalidArgument, "processing concurrency must be >= 0")
	}
	if cfg.ProcessingConcurrency > 0 {
		slots, err = newProcessingSlots(cfg.ProcessingConcurrency)
		if err != nil {
			return nil, err
		}
	}
	if cfg.PartialEvery <= 0 {
		cfg.PartialEvery = 500 * time.Millisecond
	}
	if len(cfg.PartialTexts) == 0 {
		cfg.PartialTexts = []string{
			"你好",
			"你好，这里是",
			"你好，这里是 Mock ASR",
		}
	}
	if cfg.FinalText == "" {
		cfg.FinalText = "你好，这里是 Mock ASR 的最终识别结果"
	}
	if cfg.EnableReplay {
		if cfg.ReplayProfile == "" {
			cfg.ReplayProfile = "mock-replay-v1"
		}
		if cfg.SegmentBytes == 0 {
			cfg.SegmentBytes = 640_000
		}
		if cfg.MaxAudioBytes == 0 {
			cfg.MaxAudioBytes = 19_200_000
		}
		if cfg.SegmentBytes%audio.BytesDepth != 0 || cfg.MaxAudioBytes < cfg.SegmentBytes || cfg.MaxAudioBytes%audio.BytesDepth != 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid replay segment/max audio bytes")
		}
	}

	return &Worker{
		cfg:   cfg,
		slots: slots,
	}, nil
}

// processChunk 模拟当前有效音频块的处理。
// 等待名额和处理期间均响应 ctx 取消；取得的名额在返回前归还。
// 本方法不更新处理计数，也不发送进度或识别结果。
func (w *Worker) processChunk(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if w.slots != nil {
		release, err := w.slots.acquire(ctx)
		if err != nil {
			return err
		}
		defer release()
	}
	if err := wait(ctx, w.cfg.ProcessingDelay); err != nil {
		return err
	}
	return ctx.Err()
}

// StreamingRecognize 模拟真实 ASR 的双向流式 RPC。
func (w *Worker) StreamingRecognize(stream asrv1.ASRService_StreamingRecognizeServer) error {
	w.activeStreams.Add(1)
	w.totalStreams.Add(1)
	defer w.activeStreams.Add(-1)

	if w.cfg.EnableReplay {
		return w.streamingRecognizeReplay(stream)
	}

	ctx := stream.Context()

	var (
		totalBytes      int                  // 本次 stream 已完成模拟处理的 PCM 总字节数
		partialIndex    int                  // 下一次应该返回哪个 partial 文本
		nextPartialAt   = w.cfg.PartialEvery // 下一次 partial 应该出现在音频时间轴的哪个位置
		processedChunks int                  // 本条 stream 已完成模拟处理的有效音频块数
		pauseApplied    bool                 // 本条 stream 是否已经执行过一次暂停
	)

	for {

		if w.cfg.StallAfterChunks > 0 &&
			processedChunks >= w.cfg.StallAfterChunks {
			// 故障注入：不再读取输入，只等待 RPC 被取消。
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		}

		if w.cfg.PauseAfterChunks > 0 && w.cfg.PauseDuration > 0 && !pauseApplied && processedChunks >= w.cfg.PauseAfterChunks {
			pauseApplied = true
			if err := wait(ctx, w.cfg.PauseDuration); err != nil {
				return status.FromContextError(err).Err()
			}
		}

		req, err := stream.Recv()

		switch {
		case errors.Is(err, io.EOF):
			// 客户端调用 CloseSend 后，服务端的 Recv() 会返回 io.EOF。Mock Worker 利用这个信号判断“本次音频已经发送完成”。
			if totalBytes == 0 {
				return status.Error(codes.InvalidArgument, "no audio received")
			}

			return w.sendFinal(ctx, stream, uint64(totalBytes))

		case err != nil:
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}

			return status.Errorf(codes.Internal, "receive audio: %v", err)
		}

		audioChunk := req.GetData()
		if len(audioChunk) == 0 {
			continue
		}
		if len(audioChunk)%audio.BytesDepth != 0 {
			return status.Errorf(codes.InvalidArgument, "invalid PCM chunk size %d: must align to %d-byte samples", len(audioChunk), audio.BytesDepth)
		}
		// 模拟处理耗时: 获取名额、处理、释放
		procStart := time.Now()
		if err := w.processChunk(ctx); err != nil {
			return status.FromContextError(err).Err()
		}
		elapsedUs := uint64(time.Since(procStart).Microseconds())
		if elapsedUs == 0 {
			elapsedUs = 1
		}
		w.procHist.observe(elapsedUs)
		w.chunksProcessed.Add(1)

		totalBytes += len(audioChunk)
		processedChunks++

		// 发送累计进度
		if err := w.sendProgress(stream, uint64(totalBytes)); err != nil {
			return err
		}

		audioElapsed := audio.DurationFromBytes(totalBytes)

		for (w.cfg.EmitInputAnchors || partialIndex < len(w.cfg.PartialTexts)) && audioElapsed >= nextPartialAt {
			text := w.cfg.PartialTexts[partialIndex%len(w.cfg.PartialTexts)]
			if err := w.sendPartial(ctx, stream, text, uint64(totalBytes)); err != nil {
				return err
			}
			partialIndex++
			nextPartialAt += w.cfg.PartialEvery
		}
	}
}

// sendPartial 向客户端发送一次模拟的中间识别结果。
func (w *Worker) sendPartial(ctx context.Context, stream asrv1.ASRService_StreamingRecognizeServer, text string, endOffset uint64) error {
	// 模拟真实 ASR 推理产生的处理延迟。
	if err := wait(ctx, w.cfg.ResponseDelay); err != nil {
		return err
	}

	resp := &asrv1.StreamingRecognizeResponse{
		SegmentId: "1",
		Text:      text,
		IsFinal:   false,
	}
	if w.cfg.EmitInputAnchors {
		resp.InputAnchor = &asrv1.ResultInputAnchor{
			EndOffset: endOffset,
			Origin:    asrv1.ResultInputAnchor_AUDIO_CHUNK,
		}
	}

	if err := stream.Send(resp); err != nil {
		return fmt.Errorf("send partial ASR result: %w", err)
	}

	return nil
}

// sendFinal 在客户端音频发送结束后返回最终识别结果。
func (w *Worker) sendFinal(ctx context.Context, stream asrv1.ASRService_StreamingRecognizeServer, endOffset uint64) error {
	if err := wait(ctx, w.cfg.ResponseDelay); err != nil {
		return err
	}

	resp := &asrv1.StreamingRecognizeResponse{
		SegmentId: "1",
		Text:      w.cfg.FinalText,
		IsFinal:   true,
	}
	if w.cfg.EmitInputAnchors {
		resp.InputAnchor = &asrv1.ResultInputAnchor{
			EndOffset: endOffset,
			Origin:    asrv1.ResultInputAnchor_INPUT_END,
		}
	}

	if err := stream.Send(resp); err != nil {
		return fmt.Errorf("send final ASR result: %w", err)
	}

	return nil
}

// sendProgress 汇报本次流连续完成模拟处理的累计音频字节数。
// 只发送进度，不携带文本字段，也不附加 ResponseDelay。
// 发送失败时由调用方结束当前流。
func (w *Worker) sendProgress(stream asrv1.ASRService_StreamingRecognizeServer, processedAudioBytes uint64) error {
	resp := &asrv1.StreamingRecognizeResponse{
		Progress: &asrv1.AudioProgress{
			ProcessedAudioBytes: processedAudioBytes,
		},
	}

	if err := stream.Send(resp); err != nil {
		return fmt.Errorf("send progress ASR result: %w", err)
	}
	return nil
}

// wait 执行可被 context 取消的延迟
func wait(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}
