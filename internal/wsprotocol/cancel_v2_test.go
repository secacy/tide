package wsprotocol

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestV2CancelWire(t *testing.T) {
	for _, raw := range []string{`{"type":"cancel"}`, ` {"type":"cancel","generation":"999"} `} {
		input, err := DecodeV2Control([]byte(raw))
		if err != nil || input.Kind != V2InputCancel || input.Offset != 0 || input.Seq != 0 || input.Payload != nil {
			t.Fatalf("cancel=%+v err=%v", input, err)
		}
	}
	for _, raw := range []string{`{"type":"cancelled"}`, `{"type":null}`, `{"type":"cancel"} {}`} {
		if _, err := DecodeV2Control([]byte(raw)); !errors.Is(err, ErrInvalidV2Input) {
			t.Fatalf("accepted invalid client control %q", raw)
		}
	}
	data, err := json.Marshal(CancelledMessage{Type: MessageTypeCancelled, Generation: ^uint64(0)})
	if err != nil || string(data) != `{"type":"cancelled","generation":"18446744073709551615"}` {
		t.Fatalf("confirmation=%s err=%v", data, err)
	}
}
