package gateway

import (
	"bytes"
	"context"
	"io"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
)

func TestWorkerInputAnchorCopiedAndDiagnosticOnly(t *testing.T) {
	response := &asrv1.StreamingRecognizeResponse{Text: "text", InputAnchor: &asrv1.ResultInputAnchor{EndOffset: 6, Origin: asrv1.ResultInputAnchor_SEGMENT_END}}
	event, err := decodeWorkerResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	response.InputAnchor.EndOffset = 100
	if !event.hasInputAnchor || event.inputAnchor.EndOffset != 6 || event.inputAnchor.Origin != "SEGMENT_END" || event.processedBytes != 0 || event.kind != workerReceiveResult {
		t.Fatal(event)
	}
	response.InputAnchor.Origin = asrv1.ResultInputAnchor_Origin(99)
	event, err = decodeWorkerResponse(response)
	if err != nil || event.inputAnchor.Origin != "99" {
		t.Fatalf("unknown origin=%+v %v", event, err)
	}
	// progress 仍只表示原有处理确认，附带诊断元数据不能改变事件语义。
	response = &asrv1.StreamingRecognizeResponse{Progress: &asrv1.AudioProgress{ProcessedAudioBytes: 2}, InputAnchor: &asrv1.ResultInputAnchor{EndOffset: 100}}
	event, err = decodeWorkerResponse(response)
	if err != nil || event.kind != workerReceiveProgress || event.processedBytes != 2 || event.hasInputAnchor {
		t.Fatal(event, err)
	}
}

func TestResultInputAnchorRetainedAndReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, feed := newDuplexWorkerFixture(t, nil, nil)
		f.start()
		messages := make(chan wsprotocol.SequencedResultMessage, 2)
		conn := writerTestConn(func(_ context.Context, typ websocket.MessageType, data []byte) error {
			messages <- decodeWriterMessage(t, typ, data)
			return nil
		})
		firstRun := startTestGenerationWriter(t, newTestGenerationWriter(t, f, 1, conn, time.Second))
		response := &asrv1.StreamingRecognizeResponse{SegmentId: "s", Text: "text", InputAnchor: &asrv1.ResultInputAnchor{EndOffset: 6, Origin: asrv1.ResultInputAnchor_SEGMENT_END}}
		feed <- workerReadStep{response: response}
		first := <-messages
		synctest.Wait()
		if first.InputAnchor == nil || first.InputAnchor.EndOffset != 6 {
			t.Fatal(first)
		}
		// 修改上游和第一次输出的指针，不应改写逻辑会话中保留的值。
		response.InputAnchor.EndOffset = 100
		first.InputAnchor.EndOffset = 200
		a, n, err := f.session.requestEnd(context.Background(), 1, 0)
		assertCoordinatorInput(t, a, n, err, true, 0, nil)
		synctest.Wait()
		feed <- workerReadStep{err: io.EOF}
		firstRun.assertExit(t, writerResultsComplete, 1, nil)
		if ok, err := f.session.reportDetach(context.Background(), 1); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if g, err := f.session.requestResume(context.Background(), 0); g != 2 || err != nil {
			t.Fatal(g, err)
		}
		secondRun := startTestGenerationWriter(t, newTestGenerationWriter(t, f, 2, conn, time.Second))
		second := <-messages
		secondRun.assertExit(t, writerResultsComplete, 1, nil)
		want := wsprotocol.SequencedResultMessage{Type: wsprotocol.MessageTypeResult, Seq: 1, SegmentID: "s", Text: "text", InputAnchor: &wsprotocol.ResultInputAnchor{EndOffset: 6, Origin: "SEGMENT_END"}}
		if !reflect.DeepEqual(second, want) {
			t.Fatalf("replay=%+v anchor=%+v", second, second.InputAnchor)
		}
		closeDeliveryFixture(t, f)
	})
}

// anchorPathWorker 通过真实 gRPC 发布普通输入、分段与整场收尾输出。
// 仅用于确定性测量接线，不模拟推理耗时或提供处理确认。
type anchorPathWorker struct {
	asrv1.UnimplementedASRServiceServer
	emit bool
}

func (w *anchorPathWorker) StreamingRecognize(s grpc.BidiStreamingServer[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse]) error {
	var end uint64
	send := func(origin asrv1.ResultInputAnchor_Origin, position uint64, final bool) error {
		r := &asrv1.StreamingRecognizeResponse{SegmentId: "s", Text: "text", IsFinal: final}
		if w.emit {
			r.InputAnchor = &asrv1.ResultInputAnchor{EndOffset: position, Origin: origin}
		}
		return s.Send(r)
	}
	for {
		r, err := s.Recv()
		if err == io.EOF {
			if err := send(asrv1.ResultInputAnchor_INPUT_END, end, false); err != nil {
				return err
			}
			return send(asrv1.ResultInputAnchor_INPUT_END, end, true)
		}
		if err != nil {
			return err
		}
		end += uint64(len(r.Data))
		if err := send(asrv1.ResultInputAnchor_AUDIO_CHUNK, end, false); err != nil {
			return err
		}
		if err := send(asrv1.ResultInputAnchor_SEGMENT_END, end-2, true); err != nil {
			return err
		}
	}
}

func TestV2ResultAnchorEndToEnd(t *testing.T) {
	for _, mode := range []string{"anchored", "old worker", "budget exhausted"} {
		t.Run(mode, func(t *testing.T) {
			f := newV2EntryFixture(t, newBaselineTCPWorkerClient(t, &anchorPathWorker{emit: mode != "old worker"}), Config{V2: &V2Config{}})
			cfg := wsclient.V2Config{URL: f.url + "/v2/asr", ChunkBytes: 4, ObserveResultLatencies: true}
			if mode == "budget exhausted" {
				cfg.MaxTimingResults = 1
			}
			client, err := wsclient.NewV2(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err := client.Run(f.ctx, io.NopCloser(bytes.NewReader([]byte("aabb"))))
			if err != nil || !result.Completed || result.AppliedSeq != 4 {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			l := result.ResultLatencies
			if l == nil || l.ResultsSeen != 4 {
				t.Fatal(l)
			}
			if mode == "budget exhausted" {
				if len(l.Samples) != 1 || l.DroppedResults != 3 {
					t.Fatal(l)
				}
			} else if len(l.Samples) != 4 || l.DroppedResults != 0 {
				t.Fatal(l)
			}
			for _, sample := range l.Samples {
				if mode == "old worker" {
					if sample.Status != "missing_anchor" || sample.Seconds != nil {
						t.Fatal(sample)
					}
				} else if sample.Status != "measured" || sample.Seconds == nil || *sample.Seconds < 0 {
					t.Fatal(sample)
				}
			}
			f.waitReturn(t)
			v2RequireIdle(t, f)
		})
	}
}
