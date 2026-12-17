package gateway

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type testServerConn struct {
	ws *websocket.Conn
}

// resultWriteGate 在握手后阻塞底层 Write，Close 必须能将其唤醒。
// 它用于确定性验证真实 WebSocket 的取消路径，不代表 TCP 缓冲容量或性能。
type resultWriteGate struct {
	enabled   atomic.Bool
	started   chan struct{}
	closed    chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

type resultWriteGateConn struct {
	net.Conn
	gate *resultWriteGate
}

func (c *resultWriteGateConn) Write(p []byte) (int, error) {
	if c.gate.enabled.Load() {
		c.gate.startOnce.Do(func() { close(c.gate.started) })
		<-c.gate.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *resultWriteGateConn) Close() error {
	err := c.Conn.Close()
	c.gate.closeOnce.Do(func() { close(c.gate.closed) })
	return err
}

// resultWriteGateListener 仅包装本测试的一条客户端连接。
type resultWriteGateListener struct {
	net.Listener
	gate *resultWriteGate
}

func (l *resultWriteGateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &resultWriteGateConn{Conn: c, gate: l.gate}, nil
}

// newLegacyResultWriteFixture 建立真实 WebSocket 连接对及可控底层写入门。
// handler 保持存活直至测试清理，避免其 defer 提前关闭连接。
func newLegacyResultWriteFixture(t *testing.T, _ time.Duration, blocked bool) (*testServerConn, *websocket.Conn, *resultWriteGate) {
	t.Helper()
	gate := &resultWriteGate{started: make(chan struct{}), closed: make(chan struct{})}
	ready := make(chan *testServerConn, 1)
	finish := make(chan struct{})
	handlerDone := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		ws, err := websocket.Accept(rw, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		defer ws.CloseNow()
		gate.enabled.Store(blocked)
		ready <- &testServerConn{ws: ws}
		<-finish
	}))
	server.Listener = &resultWriteGateListener{Listener: server.Listener, gate: gate}
	server.Start()
	var client *websocket.Conn
	t.Cleanup(func() {
		gate.closeOnce.Do(func() { close(gate.closed) })
		if client != nil {
			_ = client.CloseNow()
		}
		close(finish)
		server.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var err error
	client, _, err = websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-ready:
		return s, client, gate
	case <-handlerDone:
		t.Fatal("handler exited before initialization")
	case <-ctx.Done():
		t.Fatal("writer initialization timeout")
	}
	return nil, nil, nil
}
