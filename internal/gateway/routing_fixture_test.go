package gateway

import (
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// routingBackend 回显后端 ID 与会话音频，检测同流混入另一会话数据。
// started/exits 是测试观测，不是生产会话计数或容量指标。
type routingBackend struct {
	asrv1.UnimplementedASRServiceServer
	id      string
	started atomic.Int64
	exits   chan error
}

func (w *routingBackend) StreamingRecognize(stream grpc.BidiStreamingServer[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse]) (err error) {
	w.started.Add(1)
	defer func() { w.exits <- err }()
	var sessionID string
	for {
		req, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return stream.Send(&asrv1.StreamingRecognizeResponse{SegmentId: sessionID, Text: w.id + ":" + sessionID + ":tail", IsFinal: true})
		}
		if recvErr != nil {
			return recvErr
		}
		id, _, ok := strings.Cut(string(req.GetData()), ":")
		if !ok || (sessionID != "" && sessionID != id) {
			return status.Error(codes.InvalidArgument, "audio crossed session boundary")
		}
		sessionID = id
		if err := stream.Send(&asrv1.StreamingRecognizeResponse{SegmentId: id, Text: w.id + ":" + string(req.GetData())}); err != nil {
			return err
		}
	}
}

func newRoutingBackends(t *testing.T) ([]workerpool.Worker, []*routingBackend) {
	t.Helper()
	var workers []workerpool.Worker
	var backends []*routingBackend
	for _, id := range []string{"A", "B"} {
		backend := &routingBackend{id: id, exits: make(chan error, 128)}
		workers = append(workers, workerpool.Worker{ID: id, Client: newBaselineTCPWorkerClient(t, backend)})
		backends = append(backends, backend)
	}
	return workers, backends
}
