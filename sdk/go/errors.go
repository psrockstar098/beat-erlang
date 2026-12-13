package beat

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
)

// Error taxonomy, in lockstep with the C SDK's beat_status
// (docs/sdk.md has the parity table). Typed sentinels:
//
//	ErrInvalidToken  BEAT_ERR_INVALID_TOKEN (client-side, nothing sent)
//	*ServerError     BEAT_ERR_SERVER        (-ERR reply, message kept)
//	ErrIO            BEAT_ERR_IO            (dial/read/write failure)
//	ErrTimeout       BEAT_ERR_TIMEOUT       (deadline exceeded)
//	ErrClosed        BEAT_ERR_CLOSED        (local client/pool closed)
//	ErrProtocol      BEAT_ERR_PROTOCOL      (reply off-spec)
//	ErrPoolExhausted BEAT_ERR_POOL_EXHAUSTED (TryAcquire, no slot)
//	ErrTLS           BEAT_ERR_TLS           (TLS handshake/verify)
//
// C also has BEAT_ERR_NOMEM (allocation failure); Go has no equivalent
// (the runtime aborts on OOM). Go additionally surfaces context errors
// (context.Canceled / context.DeadlineExceeded) from the *Context
// methods, which C expresses as BEAT_ERR_TIMEOUT via beat_set_timeout.
//
// IO and timeout errors wrap the underlying net/os error, so
// errors.Is/As against e.g. os.ErrDeadlineExceeded or *net.OpError
// keeps working exactly as before.
var (
	ErrIO            = errors.New("beat: io error")
	ErrTimeout       = errors.New("beat: timeout")
	ErrTLS           = errors.New("beat: tls error")
	ErrPoolExhausted = errors.New("beat: pool exhausted")
)

// ErrorKind classifies an SDK error, mirroring C beat_status values.
type ErrorKind int

const (
	KindOK ErrorKind = iota
	KindInvalidToken
	KindServer
	KindIO
	KindTimeout
	KindClosed
	KindProtocol
	KindPoolExhausted
	KindTLS
	KindCanceled // Go only: context.Canceled
	KindUnknown  // not an SDK error
)

// String returns the same token as C beat_status_str().
func (k ErrorKind) String() string {
	switch k {
	case KindOK:
		return "ok"
	case KindInvalidToken:
		return "invalid_token"
	case KindServer:
		return "server"
	case KindIO:
		return "io"
	case KindTimeout:
		return "timeout"
	case KindClosed:
		return "closed"
	case KindProtocol:
		return "protocol"
	case KindPoolExhausted:
		return "pool_exhausted"
	case KindTLS:
		return "tls"
	case KindCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// Kind classifies err (nil -> KindOK). Use it for metrics/logging and
// for the one retry decision the SDK endorses: redialing after
// KindIO/KindTimeout on connect (see DialWithBackoff). A KindIO or
// KindTimeout from a write operation is NOT safe to retry blindly:
// the write may or may not have applied.
func Kind(err error) ErrorKind {
	if err == nil {
		return KindOK
	}
	var se *ServerError
	var ve *Error
	switch {
	case errors.As(err, &ve):
		if ve.kind != KindOK {
			return ve.kind
		}
		return KindServer
	case errors.As(err, &se):
		return KindServer
	case errors.Is(err, ErrInvalidToken):
		return KindInvalidToken
	case errors.Is(err, ErrClosed):
		return KindClosed
	case errors.Is(err, ErrProtocol):
		return KindProtocol
	case errors.Is(err, ErrPoolExhausted):
		return KindPoolExhausted
	case errors.Is(err, ErrTLS):
		return KindTLS
	case errors.Is(err, context.Canceled):
		return KindCanceled
	case errors.Is(err, ErrTimeout),
		errors.Is(err, os.ErrDeadlineExceeded),
		errors.Is(err, context.DeadlineExceeded):
		return KindTimeout
	case errors.Is(err, ErrIO):
		return KindIO
	}
	var ne net.Error
	if errors.As(err, &ne) {
		if ne.Timeout() {
			return KindTimeout
		}
		return KindIO
	}
	return KindUnknown
}

// DialRetryable reports whether err is a connect failure worth
// redialing after backoff (IO/timeout). TLS verification failures,
// invalid tokens and server errors are not dial-retryable.
func DialRetryable(err error) bool {
	k := Kind(err)
	return k == KindIO || k == KindTimeout
}

// wrapIO tags a transport error as ErrTimeout or ErrIO, preserving the
// underlying error for errors.Is/As. Already-typed SDK errors pass
// through unchanged. Error path only: zero cost on success.
func wrapIO(err error) error {
	if err == nil {
		return nil
	}
	switch Kind(err) {
	case KindServer, KindInvalidToken, KindClosed, KindProtocol,
		KindPoolExhausted, KindTLS, KindCanceled:
		return err
	case KindTimeout:
		if errors.Is(err, ErrTimeout) {
			return err
		}
		return fmt.Errorf("%w: %w", ErrTimeout, err)
	default:
		if errors.Is(err, ErrIO) {
			return err
		}
		return fmt.Errorf("%w: %w", ErrIO, err)
	}
}
