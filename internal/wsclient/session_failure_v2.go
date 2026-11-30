package wsclient

import (
	"fmt"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// V2SessionError means the server terminated this logical session. It is not a
// retryable handshake rejection or a transport failure. Match Code, not text.
type V2SessionError struct{ Code wsprotocol.V2FailureCode }

func (e *V2SessionError) Error() string { return fmt.Sprintf("v2 session failed: %s", e.Code) }
