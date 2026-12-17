package wsprotocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestEncodeV2AudioFrameRoundTrip(t *testing.T) {
	payload := []byte{1, 2, 3, 4, 5, 6}
	frame := EncodeV2AudioFrame(18446744073709551615, payload)
	// Mutating original payload must not mutate encoded frame.
	payload[0] = 99

	decoded, err := DecodeV2Audio(frame)
	if err != nil {
		t.Fatalf("DecodeV2Audio failed: %v", err)
	}
	if decoded.Kind != V2InputAudio || decoded.Offset != ^uint64(0) || !bytes.Equal(decoded.Payload, []byte{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("unexpected decoded audio: %+v", decoded)
	}
}

func TestV2EndAndResultAckWireFormat(t *testing.T) {
	endRaw, err := json.Marshal(V2EndMessage{Type: MessageTypeEnd, FinalOffset: 18446744073709551615})
	if err != nil {
		t.Fatalf("marshal V2EndMessage: %v", err)
	}
	if string(endRaw) != `{"type":"end","finalOffset":"18446744073709551615"}` {
		t.Fatalf("end wire=%s", endRaw)
	}

	ackRaw, err := json.Marshal(ResultAckMessage{Type: MessageTypeResultAck, Seq: 9007199254740993})
	if err != nil {
		t.Fatalf("marshal ResultAckMessage: %v", err)
	}
	if string(ackRaw) != `{"type":"result_ack","seq":"9007199254740993"}` {
		t.Fatalf("ack wire=%s", ackRaw)
	}
}

func TestDecodeV2ServerMessage(t *testing.T) {
	t.Run("exact_uint64", func(t *testing.T) {
		msg, err := DecodeV2ServerMessage([]byte(`{"type":"result","seq":"18446744073709551615","segmentId":"","text":"","isFinal":false}`))
		if err != nil || msg.Type != MessageTypeResult || msg.Result.Seq != ^uint64(0) {
			t.Fatalf("msg=%+v err=%v", msg, err)
		}
	})
	t.Run("unknown_error_code", func(t *testing.T) {
		msg, err := DecodeV2ServerMessage([]byte(`{"type":"error","code":"future_code","message":"secret"}`))
		if err != nil || msg.Type != MessageTypeError || msg.EntryError.Code != "future_code" {
			t.Fatalf("msg=%+v err=%v", msg, err)
		}
	})
	t.Run("failed_requires_code_and_generation", func(t *testing.T) {
		for _, raw := range []string{
			`{"type":"failed","code":"","generation":"1"}`,
			`{"type":"failed","code":"migration_exhausted","generation":"0"}`,
			`{"type":"failed","code":"migration_exhausted"}`,
		} {
			if msg, err := DecodeV2ServerMessage([]byte(raw)); !errors.Is(err, ErrInvalidV2ServerMessage) || msg.Type != "" {
				t.Fatalf("raw=%s msg=%+v err=%v", raw, msg, err)
			}
		}
		msg, err := DecodeV2ServerMessage([]byte(`{"type":"failed","code":"migration_exhausted","generation":"2"}`))
		if err != nil || msg.Type != MessageTypeFailed || msg.Failed.Code != V2FailureMigrationExpired || msg.Failed.Generation != 2 {
			t.Fatalf("msg=%+v err=%v", msg, err)
		}
	})
	for name, data := range map[string]string{
		"null": "null", "array": "[]", "missing_type": "{}", "unknown_type": `{"type":"future"}`,
		"bad_json":                    `{"type":"ready","resumeToken":"secret"`,
		"number_seq":                  `{"type":"result","seq":1}`,
		"overflow":                    `{"type":"result","seq":"18446744073709551616"}`,
		"credential_in_numeric_error": `{"type":"ready","generation":"secret"}`,
		"empty_code":                  `{"type":"error","code":""}`,
		"trailing":                    `{"type":"result"} {}`,
	} {
		t.Run(name, func(t *testing.T) {
			msg, err := DecodeV2ServerMessage([]byte(data))
			if !errors.Is(err, ErrInvalidV2ServerMessage) || msg.Type != "" || strings.Contains(err.Error(), "secret") {
				t.Fatalf("msg=%+v err=%v", msg, err)
			}
		})
	}
}
