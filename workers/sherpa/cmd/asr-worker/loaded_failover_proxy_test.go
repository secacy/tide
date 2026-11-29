package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"golang.org/x/sync/errgroup"
)

type loadedProxyData struct {
	CutNS        int64 `json:"cut_ns"`
	ReadyNS      int64 `json:"ready_ns"`
	Refused      int   `json:"refused"`
	Connections  int   `json:"connections"`
	SameIdentity bool  `json:"same_identity"`
}
type loadedProxy struct {
	mu       sync.Mutex
	data     loadedProxyData
	until    time.Time
	identity string
	server   *httptest.Server
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func newLoadedProxy(parent context.Context, target string, epoch time.Time, trigger chan<- struct{}) *loadedProxy {
	ctx, cancel := context.WithCancel(parent)
	p := &loadedProxy{cancel: cancel}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.wg.Add(1)
		defer p.wg.Done()
		p.mu.Lock()
		if time.Now().Before(p.until) {
			p.data.Refused++
			p.mu.Unlock()
			http.Error(w, "injected outage", 503)
			return
		}
		p.data.Connections++
		p.mu.Unlock()
		front, e := websocket.Accept(w, r, nil)
		if e != nil {
			return
		}
		defer front.CloseNow()
		back, _, e := websocket.Dial(ctx, target, nil)
		if e != nil {
			return
		}
		defer back.CloseNow()
		group, c := errgroup.WithContext(ctx)
		group.Go(func() error {
			for {
				typ, data, err := front.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageBinary {
					a, err := wsprotocol.DecodeV2Audio(data)
					if err != nil {
						return err
					}
					p.mu.Lock()
					cut := a.Offset == 256000 && p.data.CutNS == 0
					if cut {
						p.data.CutNS = time.Since(epoch).Nanoseconds()
						p.until = time.Now().Add(5 * time.Second)
					}
					p.mu.Unlock()
					if cut {
						select {
						case trigger <- struct{}{}:
						case <-c.Done():
						}
						return io.ErrUnexpectedEOF
					}
				}
				if err = back.Write(c, typ, data); err != nil {
					return err
				}
			}
		})
		group.Go(func() error {
			for {
				typ, data, err := back.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageText {
					var v struct{ Type, SessionID string }
					if json.Unmarshal(data, &v) == nil && v.Type == "ready" {
						p.mu.Lock()
						if p.identity == "" {
							p.identity = v.SessionID
						} else {
							p.data.ReadyNS = time.Since(epoch).Nanoseconds()
							p.data.SameIdentity = v.SessionID != "" && v.SessionID == p.identity
						}
						p.mu.Unlock()
					}
				}
				if err = front.Write(c, typ, data); err != nil {
					return err
				}
			}
		})
		_ = group.Wait()
	}))
	return p
}
func (p *loadedProxy) url() string               { return strings.Replace(p.server.URL, "http://", "ws://", 1) }
func (p *loadedProxy) snapshot() loadedProxyData { p.mu.Lock(); defer p.mu.Unlock(); return p.data }
func (p *loadedProxy) close()                    { p.cancel(); p.server.Close(); p.wg.Wait() }
