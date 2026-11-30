package wsclient

import (
	"errors"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"testing"
	"testing/synctest"
)

func TestV2SessionFailureIsTerminalAndClassified(t *testing.T) {
	for _, code := range []wsprotocol.V2FailureCode{wsprotocol.V2FailureMigrationExpired, wsprotocol.V2FailureReplayBudget, wsprotocol.V2FailureReplayMismatch, "future_failure"} {
		t.Run(string(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := v2TestClient(t, V2Config{URL: "ws://test", Resume: &V2ResumeConfig{}})
				_, conn, source, _, done := startCancelRun(t, c, nil)
				conn.send(wsprotocol.FailedMessage{Type: wsprotocol.MessageTypeFailed, Generation: 1, Code: code})
				out := <-done
				var failure *V2SessionError
				if !errors.As(out.err, &failure) || failure.Code != code || out.result.Completed || out.result.ResumeAttempts != 0 {
					t.Fatalf("%+v err=%v", out, out.err)
				}
				v2CheckClosed(t, source)
			})
		})
	}
}
func TestV2SessionFailureRejectsOtherGenerationAndMissingIdentity(t *testing.T) {
	for _, payload := range []string{`{"type":"failed","generation":"2","code":"replay_mismatch"}`, `{"type":"failed","code":"replay_mismatch"}`, `{"type":"failed","generation":"1"}`} {
		synctest.Test(t, func(t *testing.T) {
			c := v2TestClient(t, V2Config{URL: "ws://test", Resume: &V2ResumeConfig{}})
			_, conn, source, _, done := startCancelRun(t, c, nil)
			conn.reads <- v2ReadEvent{data: []byte(payload)}
			out := <-done
			if !errors.Is(out.err, errV2ClientProtocol) || out.result.Completed || out.result.ResumeAttempts != 0 {
				t.Fatal(out)
			}
			v2CheckClosed(t, source)
		})
	}
}
