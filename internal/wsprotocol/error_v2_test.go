package wsprotocol

import (
	"encoding/json"
	"testing"
)

func TestV2ErrorWireContract(t *testing.T) {
	message := V2ErrorMessage{Type: MessageTypeError, Code: V2ErrorSessionBusy, Message: "session busy"}
	data, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"type":"error","code":"session_busy","message":"session busy"}` {
		t.Fatal("wire format changed", string(data))
	}
	var decoded V2ErrorMessage
	if err := json.Unmarshal(data, &decoded); err != nil || decoded != message {
		t.Fatal(decoded, err)
	}
}
