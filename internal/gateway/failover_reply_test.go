package gateway

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
)

// A handled command's result must survive normal stream completion. In
// particular the coordinator must not mistake the last result's successful
// commit for an EOF merely because the owner has also closed done.
func TestReplayCommandReplySurvivesStreamCompletion(t *testing.T) {
	for _, reply := range []error{nil, errors.New("handled command failure")} {
		t.Run(map[bool]string{true: "success", false: "error"}[reply == nil], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				for i := 0; i < 64; i++ {
					s := &failoverStream{ctx: context.Background(), commands: make(chan replayCommand), done: make(chan struct{})}
					result := make(chan error, 1)
					go func() { result <- s.submit(replayCommand{kind: replayCmdCommit}) }()
					synctest.Wait() // submit is blocked handing the command to its owner.
					command := <-s.commands
					command.reply <- reply
					close(s.done)
					synctest.Wait()
					if got := <-result; !errors.Is(got, reply) {
						t.Errorf("handled command lost its reply: got %v, want %v", got, reply)
					}
				}
			})
		})
	}
}

func TestReplayCommandWithoutReplyReportsTerminal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &failoverStream{ctx: context.Background(), commands: make(chan replayCommand), done: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- s.submit(replayCommand{kind: replayCmdCommit}) }()
		synctest.Wait()
		<-s.commands // Owner exits without processing the command.
		close(s.done)
		synctest.Wait()
		if err := <-result; !errors.Is(err, io.EOF) {
			t.Fatalf("unhandled command got %v, want terminal EOF", err)
		}
	})
}
