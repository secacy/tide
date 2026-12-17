package workerpool

import (
	"context"
	"sync/atomic"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
)

type multiConnASRClient struct {
	clients []asrv1.ASRServiceClient
	next    atomic.Uint64
}

// NewMultiConnASRClient 在单 Worker 配置多条独立 TCP/HTTP2 连接时按原子轮转分派流。
func NewMultiConnASRClient(clients []asrv1.ASRServiceClient) asrv1.ASRServiceClient {
	if len(clients) == 1 {
		return clients[0]
	}
	copied := make([]asrv1.ASRServiceClient, len(clients))
	copy(copied, clients)
	return &multiConnASRClient{clients: copied}
}

func (m *multiConnASRClient) StreamingRecognize(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse], error) {
	idx := (m.next.Add(1) - 1) % uint64(len(m.clients))
	return m.clients[idx].StreamingRecognize(ctx, opts...)
}
