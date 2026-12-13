package beat

// BEAT Protocol v2.2.1 client support (spec: beat-protocol-design.md,
// FINAL v2.2.1). 8-byte frame header, optional correlation id (HAS_ID,
// flag bit1), extension TLV block (HAS_EXT, flag bit4), QUIET, BATCH
// envelope, PUSH demux, HELLO negotiation with directional limits,
// durability L0-L3, structured errors carrying execution_state.
//
// Negotiation (Options.Protocol):
//   - ProtocolAuto (default): binary HELLO frame first; if the server
//     is v1-only (text -ERR, timeout, VERSION/FEATURE error), retry
//     once with the text "HELLO 2\n" entry, then fall back to v1 on a
//     fresh connection. Never falls back when an auth token is set
//     (downgrade protection, spec section 23).
//   - ProtocolV2: v2 or error.
//   - ProtocolV1: skip negotiation, speak the line protocol.
//
// Retry contract (spec section 22): errors carry ExecutionState.
// NOT_EXECUTED is safe to retry (even mutations, same idempotency
// key). MAYBE_COMMITTED is never auto-retried by this SDK; timeout/IO
// after a frame was flushed maps to MAYBE_COMMITTED, before flush to
// NOT_EXECUTED. QUIET writes have no ack: success means "flushed",
// never "applied" or "durable".

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"time"
	"unsafe"
)

// Protocol selects wire negotiation (Options.Protocol).
type Protocol int

const (
	ProtocolAuto   Protocol = iota // v2.2.1, then HELLO 2, then v1
	ProtocolV1                     // v1 line protocol only
	ProtocolV2                     // v2.2.1, HELLO 2 / v1 fallback
	ProtocolHello2                 // HELLO 2 framing only
	ProtocolV2Only                 // v2.2.1 or error
)

// wireKind is the negotiated transport framing.
type wireKind int

const (
	wireV1 wireKind = iota
	wireHello2
	wireV221
)

// Feature bits (spec section 15).
const (
	FeatureBatch            uint32 = 1 << 0
	FeaturePushSameConn     uint32 = 1 << 1
	FeatureQuiet            uint32 = 1 << 2
	FeatureHasID            uint32 = 1 << 3
	FeatureDeadline         uint32 = 1 << 4
	FeatureIdempotency      uint32 = 1 << 5
	FeatureDurabilityLevels uint32 = 1 << 6
	FeatureAuth             uint32 = 1 << 7
	FeatureHashOps          uint32 = 1 << 8
	FeatureMGetMSet         uint32 = 1 << 9

	featuresAll = 0x3FF
)

// Opcodes (spec section 4).
const (
	opHello       = 0x00
	opPing        = 0x01
	opGet         = 0x02
	opSet         = 0x03
	opDel         = 0x04
	opIncr        = 0x05
	opIncrBy      = 0x06
	opDecrBy      = 0x07
	opSetCtr      = 0x08
	opAddSet      = 0x09
	opDelSet      = 0x0A
	opHasSet      = 0x0B
	opCard        = 0x0C
	opMembers     = 0x0D
	opExpire      = 0x0E
	opTTL         = 0x0F
	opSetEx       = 0x10
	opAddSetEx    = 0x11
	opPublish     = 0x12
	opSubscribe   = 0x13
	opPSubscribe  = 0x14
	opUnsubscribe = 0x15
	opChannels    = 0x16
	opBatch       = 0x17
	opStats       = 0x18
	opAuth        = 0x19
	opQuit        = 0x1A
	opCancel      = 0x1B
	opHSet        = 0x20
	opHGet        = 0x21
	opHDel        = 0x22
	opHGetAll     = 0x23
	opHLen        = 0x24
	opHIncrBy     = 0x25
	opScan        = 0x26
	opMGet        = 0x27
	opMSet        = 0x28
)

// Reply types (spec section 3.2).
const (
	replyOK         = 0x00
	replyValue      = 0x01
	replyInt        = 0x02
	replyBool       = 0x03
	replyNull       = 0x04
	replyArray      = 0x05
	replyMap        = 0x06
	replyError      = 0x07
	replyPush       = 0x08
	replyBatchReply = 0x09
)

const (
	flagQuiet  = 1 << 0
	flagHasID  = 1 << 1
	flagBatch  = 1 << 2 // request BATCH marker; reply MORE
	flagMore   = 1 << 2
	flagHasExt = 1 << 4
)

// Durability levels (spec section 19, sole normative names):
// L0 APPLIED_MEMORY, L1 WAL_BUFFERED, L2 WAL_WRITTEN, L3 WAL_FSYNCED.
type Durability int8

const (
	DurabilityServerDefault Durability = iota // use HELLO default
	DurabilityL0                              // APPLIED_MEMORY
	DurabilityL1                              // WAL_BUFFERED
	DurabilityL2                              // WAL_WRITTEN
	DurabilityL3                              // WAL_FSYNCED
)

// wire returns the level 0-3, or -1 for server default.
func (d Durability) wire() int { return int(d) - 1 }

// ExecutionState is the retry contract of an error (spec section 22).
type ExecutionState uint8

const (
	NotExecuted     ExecutionState = 0 // guaranteed no effect; safe to retry
	MaybeCommitted  ExecutionState = 1 // effect unknown; never auto-retry mutations
	ExecutedPartial ExecutionState = 2 // some items applied; see AppliedCount/Bitmap
	ExecutedFailed  ExecutionState = 3 // ran, failed, no state change by design
)

func (s ExecutionState) String() string {
	switch s {
	case NotExecuted:
		return "NOT_EXECUTED"
	case MaybeCommitted:
		return "MAYBE_COMMITTED"
	case ExecutedPartial:
		return "EXECUTED_PARTIAL"
	case ExecutedFailed:
		return "EXECUTED_FAILED"
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

// ErrorCode is a structured v2 error code (spec section 22). Code 0 is
// used for client-generated errors (IO/timeout/protocol/unsupported).
type ErrorCode uint16

const (
	CodeNone                  ErrorCode = 0
	CodeMalformed             ErrorCode = 1
	CodeUnknownOp             ErrorCode = 2
	CodeUnknownExtension      ErrorCode = 3
	CodeVersion               ErrorCode = 4
	CodeFeature               ErrorCode = 5
	CodeNotNegotiated         ErrorCode = 6
	CodeAlreadyNegotiated     ErrorCode = 7
	CodeUnauthenticated       ErrorCode = 8
	CodeForbidden             ErrorCode = 9
	CodeTooLarge              ErrorCode = 10
	CodeOverloaded            ErrorCode = 11
	CodeDeadlineExceeded      ErrorCode = 12
	CodeCancelled             ErrorCode = 13
	CodeTypeError             ErrorCode = 14
	CodeOverflow              ErrorCode = 15
	CodeIdempotencyConflict   ErrorCode = 16
	CodeInProgress            ErrorCode = 17
	CodeDurabilityUnsupported ErrorCode = 18
	CodeCursorExpired         ErrorCode = 19
	CodeUnavailable           ErrorCode = 20
	CodeInternal              ErrorCode = 21
)

func (c ErrorCode) String() string {
	names := [...]string{"NONE", "MALFORMED", "UNKNOWN_OP", "UNKNOWN_EXTENSION",
		"VERSION", "FEATURE", "NOT_NEGOTIATED", "ALREADY_NEGOTIATED",
		"UNAUTHENTICATED", "FORBIDDEN", "TOO_LARGE", "OVERLOADED",
		"DEADLINE_EXCEEDED", "CANCELLED", "TYPE_ERROR", "OVERFLOW",
		"IDEMPOTENCY_CONFLICT", "IN_PROGRESS", "DURABILITY_UNSUPPORTED",
		"CURSOR_EXPIRED", "UNAVAILABLE", "INTERNAL"}
	if int(c) < len(names) {
		return names[c]
	}
	return fmt.Sprintf("code(%d)", uint16(c))
}

// ErrUnsupported: operation not available on the negotiated protocol
// (e.g. hash ops on a v1 connection). Nothing was sent: NOT_EXECUTED.
var ErrUnsupported = errors.New("beat: operation not supported on negotiated protocol")

// Error is a structured v2 error (server ERROR frame, or a
// client-generated IO/timeout/protocol failure mapped onto the same
// execution_state vocabulary). Kind(err) classifies it as KindServer
// for server codes, KindIO/KindTimeout/KindProtocol otherwise.
type Error struct {
	Code            ErrorCode
	State           ExecutionState
	Retryable       bool // advisory; never overrides State
	Message         string
	AppliedCount    uint32 // EXECUTED_PARTIAL: items definitely applied
	HasApplied      bool
	Bitmap          []byte // EXECUTED_PARTIAL outcome bitmap (LSB-first)
	MissingFeatures uint32
	LimitName       string
	LimitValue      uint64
	TraceID         []byte
	cause           error // client-side transport cause, if any
	kind            ErrorKind
}

func (e *Error) Error() string {
	if e.Code != CodeNone {
		return fmt.Sprintf("beat: %s (%s, retryable=%v): %s",
			e.Code, e.State, e.Retryable, e.Message)
	}
	if e.cause != nil {
		return fmt.Sprintf("beat: %s (%s): %v", e.Message, e.State, e.cause)
	}
	return fmt.Sprintf("beat: %s (%s)", e.Message, e.State)
}

func (e *Error) Unwrap() error { return e.cause }

// ExecutionStateOf extracts the execution state from an SDK error.
// ok=false when err carries no state (e.g. ErrInvalidToken, context).
func ExecutionStateOf(err error) (ExecutionState, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e.State, true
	}
	return NotExecuted, false
}

// MaybeCommittedErr reports whether err's outcome is unknown and a
// mutation must not be auto-retried (spec section 22).
func MaybeCommittedErr(err error) bool {
	s, ok := ExecutionStateOf(err)
	return ok && s == MaybeCommitted
}

// SafeToRetry reports whether the server/client guarantees the op had
// no effect (NOT_EXECUTED). It is the only blind-retry-safe state.
func SafeToRetry(err error) bool {
	s, ok := ExecutionStateOf(err)
	return err != nil && ok && s == NotExecuted
}

func clientErr(kind ErrorKind, state ExecutionState, msg string, cause error) *Error {
	return &Error{State: state, Message: msg, cause: cause, kind: kind}
}

// HelloInfo is the negotiated v2 session (spec section 15).
type HelloInfo struct {
	Proto                int
	Features             uint32
	MaxKey               uint32
	MaxValue             uint32 // replies: largest VALUE server will send
	MaxValueToServer     uint32 // largest value client may send
	MaxFrameBody         uint32 // server -> client cap
	MaxFrameBodyToServer uint32 // client -> server cap
	MaxBatchOps          uint32
	MaxInflightFrames    uint32
	MaxInflightBytes     uint32
	MaxPushPayload       uint32
	DefaultDurability    int // 0-3
	MaxDurability        int // 0-3
	AuthRequired         bool
	ServerEpoch          uint64
	IdempotencyWindow    time.Duration
	NodeID               string
	ServerVersion        string
}

// HasFeature reports whether a feature bit was negotiated.
func (h *HelloInfo) HasFeature(f uint32) bool { return h != nil && h.Features&f != 0 }

// Push is one pub/sub delivery (spec section 21). Payload is a copy,
// safe to retain.
type Push struct {
	Channel string
	Pattern string // matched pattern, "" for exact subscription
	Seq     uint64 // per-channel, per-epoch; gaps mean dropped messages
	Epoch   uint64
	Payload []byte
}

// OpOptions carries per-operation v2 extensions. Zero value = plain op.
type OpOptions struct {
	Durability     Durability    // DurabilityServerDefault unless set
	Deadline       time.Duration // server-side deadline (DEADLINE feature); 0 = none
	IdempotencyKey []byte        // 16 bytes, single-key W ops only (IDEMPOTENCY feature)
	TraceID        []byte        // 16 bytes, echoed only in error detail
	Quiet          bool          // no reply; W-class/PUBLISH only (QUIET feature)
}

// Value is one typed ARRAY/MAP element (spec section 16).
type Value struct {
	Kind  ValueKind
	Bytes []byte // ValueKindBytes
	Int   int64  // ValueKindInt
	Bool  bool   // ValueKindBool
}

type ValueKind uint8

const (
	ValueNull ValueKind = iota
	ValueBytes
	ValueInt
	ValueBool
)

// ---- codec ----

type extTLV struct {
	typ byte
	val []byte
}

func appendExt(dst []byte, exts []extTLV) []byte {
	if len(exts) == 0 {
		return dst
	}
	total := 2
	for _, e := range exts {
		total += 3 + len(e.val)
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(total))
	for _, e := range exts {
		dst = append(dst, e.typ)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(e.val)))
		dst = append(dst, e.val...)
	}
	return dst
}

// appendFrame builds one request frame. body = [ext][key][args];
// body_len excludes header and correlation id (spec 3.1, frozen).
func appendFrame(dst []byte, op byte, flags byte, key, args []byte, id uint32, hasID bool, exts []extTLV) []byte {
	extLen := 0
	if len(exts) > 0 {
		flags |= flagHasExt
		extLen = 2
		for _, e := range exts {
			extLen += 3 + len(e.val)
		}
	}
	if hasID {
		flags |= flagHasID
	}
	bodyLen := extLen + len(key) + len(args)
	dst = appendFrameHeader(dst, op, flags, len(key), bodyLen, id, hasID)
	dst = appendExt(dst, exts)
	dst = append(dst, key...)
	dst = append(dst, args...)
	return dst
}

// appendFrameHeader writes the 8-byte header (+ correlation id).
func appendFrameHeader(dst []byte, op, flags byte, keyLen, bodyLen int, id uint32, hasID bool) []byte {
	if hasID {
		flags |= flagHasID
	}
	n := len(dst)
	hdr := 8
	if hasID {
		hdr = 12
	}
	if hdr == 8 {
		dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0)
	} else {
		dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	}
	dst[n] = op
	dst[n+1] = flags
	binary.LittleEndian.PutUint16(dst[n+2:], uint16(keyLen))
	binary.LittleEndian.PutUint32(dst[n+4:], uint32(bodyLen))
	if hasID {
		binary.LittleEndian.PutUint32(dst[n+8:], id)
	}
	return dst
}

// appendFrameStr is appendFrame with string key/args (no []byte
// conversions on the hot path), no extensions.
func appendFrameStr(dst []byte, op, flags byte, key, args string, id uint32, hasID bool) []byte {
	dst = appendFrameHeader(dst, op, flags, len(key), len(key)+len(args), id, hasID)
	dst = append(dst, key...)
	dst = append(dst, args...)
	return dst
}

type frame struct {
	typ    byte
	flags  byte
	id     uint32
	hasID  bool
	extRaw []byte // validated ext block incl. length prefix, or nil
	body   []byte // after ext block; aliases read buffer
}

// parseFrameHeader validates header-only invariants (spec 3.1 order:
// reserved bits, body cap) and returns total frame length, or 0 if
// more bytes are needed. capBody is the negotiated recv cap.
func parseFrameHeader(buf []byte, capBody uint32) (total int, err error) {
	if len(buf) < 8 {
		return 0, nil
	}
	flags := buf[1]
	if flags&0xE8 != 0 { // bits 3,5,6,7 reserved (bit0 checked by caller for replies)
		return 0, clientErr(KindProtocol, MaybeCommitted, "reserved flag bits set", ErrProtocol)
	}
	bodyLen := binary.LittleEndian.Uint32(buf[4:8])
	if bodyLen > capBody {
		return 0, clientErr(KindProtocol, MaybeCommitted, "frame body over negotiated cap", ErrProtocol)
	}
	total = 8 + int(bodyLen)
	if flags&flagHasID != 0 {
		total += 4
	}
	if len(buf) < total {
		return 0, nil
	}
	return total, nil
}

func decodeFrame(buf []byte) (frame, error) {
	var f frame
	f.typ = buf[0]
	f.flags = buf[1]
	if f.flags&0x01 != 0 {
		return f, clientErr(KindProtocol, MaybeCommitted, "QUIET bit set on reply", ErrProtocol)
	}
	bodyLen := int(binary.LittleEndian.Uint32(buf[4:8]))
	off := 8
	if f.flags&flagHasID != 0 {
		f.hasID = true
		f.id = binary.LittleEndian.Uint32(buf[off:])
		off += 4
	}
	body := buf[off : off+bodyLen]
	if f.flags&flagHasExt != 0 {
		if len(body) < 2 {
			return f, clientErr(KindProtocol, MaybeCommitted, "ext block truncated", ErrProtocol)
		}
		extLen := int(binary.LittleEndian.Uint16(body))
		if extLen < 2 || extLen > len(body) {
			return f, clientErr(KindProtocol, MaybeCommitted, "ext_len out of range", ErrProtocol)
		}
		p := 2
		for p < extLen {
			if p+3 > extLen {
				return f, clientErr(KindProtocol, MaybeCommitted, "ext TLV truncated", ErrProtocol)
			}
			l := int(binary.LittleEndian.Uint16(body[p+1:]))
			if p+3+l > extLen {
				return f, clientErr(KindProtocol, MaybeCommitted, "ext TLV overrun", ErrProtocol)
			}
			p += 3 + l
		}
		if p != extLen {
			return f, clientErr(KindProtocol, MaybeCommitted, "ext TLV tiling mismatch", ErrProtocol)
		}
		f.extRaw = body[:extLen]
		body = body[extLen:]
	}
	f.body = body
	return f, nil
}

func (f *frame) extVal(typ byte) ([]byte, bool) {
	b := f.extRaw
	for p := 2; p+3 <= len(b); {
		l := int(binary.LittleEndian.Uint16(b[p+1:]))
		if b[p] == typ {
			return b[p+3 : p+3+l], true
		}
		p += 3 + l
	}
	return nil, false
}

// scanReplyExt extracts DURABILITY_ACHIEVED (0x41) and DEDUPED
// (0x43) in one pass over the validated ext block.
func (f *frame) scanReplyExt(r *Result) {
	b := f.extRaw
	for p := 2; p+3 <= len(b); {
		l := int(binary.LittleEndian.Uint16(b[p+1:]))
		if l == 1 {
			switch b[p] {
			case 0x41:
				r.DurabilityAchieved = int(b[p+3])
			case 0x43:
				r.Deduped = b[p+3] != 0
			}
		}
		p += 3 + l
	}
}

func decodeErrorFrame(f frame) *Error {
	e := &Error{kind: KindServer}
	b := f.body
	if len(b) < 6 {
		e.Code = CodeInternal
		e.State = MaybeCommitted
		e.Message = "malformed ERROR frame"
		return e
	}
	e.Code = ErrorCode(binary.LittleEndian.Uint16(b))
	e.State = ExecutionState(b[2])
	e.Retryable = b[3] != 0
	detailLen := int(binary.LittleEndian.Uint16(b[4:]))
	p := 6
	end := p + detailLen
	if end > len(b) {
		end = len(b)
	}
	for p+3 <= end {
		typ := b[p]
		l := int(binary.LittleEndian.Uint16(b[p+1:]))
		if p+3+l > end {
			break
		}
		v := b[p+3 : p+3+l]
		switch typ {
		case 0x01:
			if l == 4 {
				e.AppliedCount = binary.LittleEndian.Uint32(v)
				e.HasApplied = true
			}
		case 0x02:
			if l == 4 {
				e.MissingFeatures = binary.LittleEndian.Uint32(v)
			}
		case 0x03:
			e.LimitName = string(v)
		case 0x04:
			if l == 8 {
				e.LimitValue = binary.LittleEndian.Uint64(v)
			}
		case 0x06:
			e.Bitmap = append([]byte(nil), v...)
		case 0x07:
			e.TraceID = append([]byte(nil), v...)
		}
		p += 3 + l
	}
	if end < len(b) {
		e.Message = string(b[end:])
	}
	// Reply-ext APPLIED_COUNT/OUTCOME_BITMAP are baseline (spec 14).
	if v, ok := f.extVal(0x42); ok && len(v) == 4 {
		e.AppliedCount = binary.LittleEndian.Uint32(v)
		e.HasApplied = true
	}
	if v, ok := f.extVal(0x45); ok && e.Bitmap == nil {
		e.Bitmap = append([]byte(nil), v...)
	}
	return e
}

// decodePush parses a PUSH frame. subs interns the channel string:
// a delivery on a known exact subscription reuses its string
// instead of allocating one per push.
func decodePush(f frame, subs []sub) (Push, error) {
	b := f.body
	if len(b) < 2 {
		return Push{}, clientErr(KindProtocol, MaybeCommitted, "short PUSH", ErrProtocol)
	}
	cl := int(binary.LittleEndian.Uint16(b))
	p := 2
	if p+cl+2 > len(b) {
		return Push{}, clientErr(KindProtocol, MaybeCommitted, "short PUSH channel", ErrProtocol)
	}
	ch := ""
	for _, sub := range subs {
		if cl > 0 && !sub.pattern && len(sub.channel) == cl &&
			sub.channel == unsafe.String(&b[p], cl) {
			ch = sub.channel
			break
		}
	}
	if ch == "" && cl > 0 {
		ch = string(b[p : p+cl])
	}
	p += cl
	pl := int(binary.LittleEndian.Uint16(b[p:]))
	p += 2
	if p+pl+16 > len(b) {
		return Push{}, clientErr(KindProtocol, MaybeCommitted, "short PUSH pattern", ErrProtocol)
	}
	pat := string(b[p : p+pl])
	p += pl
	seq := binary.LittleEndian.Uint64(b[p:])
	epoch := binary.LittleEndian.Uint64(b[p+8:])
	p += 16
	return Push{Channel: ch, Pattern: pat, Seq: seq, Epoch: epoch,
		Payload: append([]byte(nil), b[p:]...)}, nil
}

// decodeArray decodes ARRAY body (after optional cursor prefix handled
// by caller). Elements must tile exactly (spec 16).
func decodeArray(b []byte) ([]Value, error) {
	if len(b) < 4 {
		return nil, clientErr(KindProtocol, MaybeCommitted, "short ARRAY", ErrProtocol)
	}
	count := binary.LittleEndian.Uint32(b)
	if count > 40000 {
		return nil, clientErr(KindProtocol, MaybeCommitted, "ARRAY count over cap", ErrProtocol)
	}
	p := 4
	out := make([]Value, 0, count)
	for i := uint32(0); i < count; i++ {
		v, n, err := decodeElement(b[p:])
		if err != nil {
			return nil, err
		}
		p += n
		out = append(out, v)
	}
	if p != len(b) {
		return nil, clientErr(KindProtocol, MaybeCommitted, "ARRAY tiling mismatch", ErrProtocol)
	}
	return out, nil
}

func decodeElement(b []byte) (Value, int, error) {
	if len(b) < 5 {
		return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "short element", ErrProtocol)
	}
	tag := b[0]
	l := int(binary.LittleEndian.Uint32(b[1:]))
	if 5+l > len(b) {
		return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "element overrun", ErrProtocol)
	}
	payload := b[5 : 5+l]
	switch tag {
	case 0:
		if l != 0 {
			return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "NULL element with payload", ErrProtocol)
		}
		return Value{Kind: ValueNull}, 5, nil
	case 1:
		return Value{Kind: ValueBytes, Bytes: append([]byte(nil), payload...)}, 5 + l, nil
	case 2:
		if l != 8 {
			return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "INT element len != 8", ErrProtocol)
		}
		return Value{Kind: ValueInt, Int: int64(binary.LittleEndian.Uint64(payload))}, 5 + l, nil
	case 3:
		if l != 1 || payload[0] > 1 {
			return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "BOOL element malformed", ErrProtocol)
		}
		return Value{Kind: ValueBool, Bool: payload[0] == 1}, 5 + l, nil
	}
	return Value{}, 0, clientErr(KindProtocol, MaybeCommitted, "unknown element tag", ErrProtocol)
}

func decodeMap(b []byte) (map[string]Value, error) {
	if len(b) < 4 {
		return nil, clientErr(KindProtocol, MaybeCommitted, "short MAP", ErrProtocol)
	}
	count := binary.LittleEndian.Uint32(b)
	if count > 40000 {
		return nil, clientErr(KindProtocol, MaybeCommitted, "MAP count over cap", ErrProtocol)
	}
	p := 4
	out := make(map[string]Value, count)
	for i := uint32(0); i < count; i++ {
		if p+2 > len(b) {
			return nil, clientErr(KindProtocol, MaybeCommitted, "short MAP key", ErrProtocol)
		}
		kl := int(binary.LittleEndian.Uint16(b[p:]))
		p += 2
		if p+kl > len(b) {
			return nil, clientErr(KindProtocol, MaybeCommitted, "MAP key overrun", ErrProtocol)
		}
		k := string(b[p : p+kl])
		p += kl
		if _, dup := out[k]; dup {
			return nil, clientErr(KindProtocol, MaybeCommitted, "duplicate MAP key", ErrProtocol)
		}
		v, n, err := decodeElement(b[p:])
		if err != nil {
			return nil, err
		}
		p += n
		out[k] = v
	}
	if p != len(b) {
		return nil, clientErr(KindProtocol, MaybeCommitted, "MAP tiling mismatch", ErrProtocol)
	}
	return out, nil
}

// ---- HELLO ----

const (
	defaultMaxFrameBody = 16 * 1024 * 1024
	defaultMaxValue     = 1024 * 1024
	defaultMaxPush      = 256 * 1024
	sdkVersion          = "2.0.0"
)

func (o Options) recvCaps() (frameBody, value, push uint32) {
	frameBody, value, push = o.MaxFrameBodyRecv, o.MaxValueRecv, o.MaxPushPayloadRecv
	if frameBody == 0 {
		frameBody = defaultMaxFrameBody
	}
	if value == 0 {
		value = defaultMaxValue
	}
	if push == 0 {
		push = defaultMaxPush
	}
	return
}

func buildHelloRequest(opts Options, clientID [16]byte) []byte {
	frameBody, value, push := opts.recvCaps()
	body := make([]byte, 0, 80)
	body = binary.LittleEndian.AppendUint16(body, 2) // proto_min
	body = binary.LittleEndian.AppendUint16(body, 2) // proto_max
	body = binary.LittleEndian.AppendUint32(body, featuresAll)
	body = binary.LittleEndian.AppendUint32(body, opts.FeaturesRequired)
	body = binary.LittleEndian.AppendUint32(body, frameBody)
	body = binary.LittleEndian.AppendUint32(body, value)
	body = binary.LittleEndian.AppendUint32(body, push)
	body = append(body, clientID[:]...)
	body = appendTLV(body, 0x02, []byte("beat-go"))
	body = appendTLV(body, 0x03, []byte(sdkVersion))
	if opts.ClientName != "" {
		name := opts.ClientName
		if len(name) > 64 {
			name = name[:64]
		}
		body = appendTLV(body, 0x01, []byte(name))
	}
	out := []byte{opHello, 0}
	out = binary.LittleEndian.AppendUint16(out, 0)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(body)))
	return append(out, body...)
}

func appendTLV(dst []byte, typ byte, val []byte) []byte {
	dst = append(dst, typ)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(val)))
	return append(dst, val...)
}

func parseHelloReply(f frame) (*HelloInfo, error) {
	b := f.body
	if len(b) < 50 {
		return nil, clientErr(KindProtocol, NotExecuted, "short HELLO reply", ErrProtocol)
	}
	h := &HelloInfo{
		Proto:             int(binary.LittleEndian.Uint16(b)),
		Features:          binary.LittleEndian.Uint32(b[2:]),
		MaxKey:            binary.LittleEndian.Uint32(b[6:]),
		MaxValue:          binary.LittleEndian.Uint32(b[10:]),
		MaxFrameBody:      binary.LittleEndian.Uint32(b[14:]),
		MaxBatchOps:       binary.LittleEndian.Uint32(b[18:]),
		MaxInflightFrames: binary.LittleEndian.Uint32(b[22:]),
		MaxInflightBytes:  binary.LittleEndian.Uint32(b[26:]),
		MaxPushPayload:    binary.LittleEndian.Uint32(b[30:]),
		DefaultDurability: int(b[34]),
		MaxDurability:     int(b[35]),
		AuthRequired:      b[36] != 0,
		ServerEpoch:       binary.LittleEndian.Uint64(b[38:]),
	}
	if ms := binary.LittleEndian.Uint32(b[46:]); ms > 0 {
		h.IdempotencyWindow = time.Duration(ms) * time.Millisecond
	}
	// Directional client->server caps arrive as TLVs; default to the
	// reply-direction values when absent (older v2 server).
	h.MaxFrameBodyToServer = h.MaxFrameBody
	h.MaxValueToServer = h.MaxValue
	p := 50
	for p+3 <= len(b) {
		typ := b[p]
		l := int(binary.LittleEndian.Uint16(b[p+1:]))
		if p+3+l > len(b) {
			return nil, clientErr(KindProtocol, NotExecuted, "HELLO TLV overrun", ErrProtocol)
		}
		v := b[p+3 : p+3+l]
		switch typ {
		case 0x41:
			h.NodeID = string(v)
		case 0x42:
			h.ServerVersion = string(v)
		case 0x43:
			if l == 4 {
				h.MaxFrameBodyToServer = binary.LittleEndian.Uint32(v)
			}
		case 0x44:
			if l == 4 {
				h.MaxValueToServer = binary.LittleEndian.Uint32(v)
			}
		}
		p += 3 + l
	}
	if p != len(b) {
		return nil, clientErr(KindProtocol, NotExecuted, "HELLO TLV tiling mismatch", ErrProtocol)
	}
	if h.Proto != 2 {
		return nil, &Error{Code: CodeVersion, State: NotExecuted, kind: KindServer,
			Message: fmt.Sprintf("server selected proto %d", h.Proto)}
	}
	return h, nil
}

// ---- transport helpers shared by v1/v2 ----

// setProbeDeadline bounds negotiation reads even when Options.Timeout
// is 0, so a v1-only or blackhole server cannot hang Connect.
// Returns a restore func.
func (c *Client) setProbeDeadline(d time.Duration) func() {
	if c.fd >= 0 {
		setFdTimeout(c.fd, d)
		return func() { setFdTimeout(c.fd, c.timeout) }
	}
	if c.conn != nil {
		_ = c.conn.SetReadDeadline(time.Now().Add(d))
		return func() {
			c.deadlineAt = time.Time{}
			if c.timeout > 0 {
				c.refreshDeadline()
			} else {
				_ = c.conn.SetDeadline(time.Time{})
			}
		}
	}
	return func() {}
}

func (c *Client) probeTimeout() time.Duration {
	if c.timeout > 0 && c.timeout < 5*time.Second {
		return c.timeout
	}
	return 5 * time.Second
}

// readMoreV2 pulls one chunk into the v2 input buffer.
func (c *Client) readMoreV2() error {
	if c.noCompact {
		// Borrowed results alias inBuf: never overwrite consumed
		// bytes. Rotate to a fresh buffer when full, carrying
		// only the unconsumed tail; aliases keep the old buffer.
		if c.inHi == len(c.inBuf) {
			grow := len(c.inBuf) * 2
			if grow < 8192 {
				grow = 8192
			}
			nb := make([]byte, grow)
			n := copy(nb, c.inBuf[c.inLo:c.inHi])
			c.inBuf, c.inLo, c.inHi = nb, 0, n
		}
	} else {
		if c.inLo > 0 {
			c.inHi = copy(c.inBuf, c.inBuf[c.inLo:c.inHi])
			c.inLo = 0
		}
		if c.inHi == len(c.inBuf) {
			grow := len(c.inBuf) * 2
			if grow < 8192 {
				grow = 8192
			}
			nb := make([]byte, grow)
			copy(nb, c.inBuf[:c.inHi])
			c.inBuf = nb
		}
	}
	n, err := c.read(c.inBuf[c.inHi:])
	if err != nil {
		return err
	}
	if n == 0 {
		return os.ErrClosed
	}
	c.inHi += n
	return nil
}

// readRawFrame reads one complete reply frame (no PUSH demux).
// The returned frame body aliases the input buffer: valid until the
// next read. capBody bounds body_len before allocation (spec 3.1).
func (c *Client) readRawFrame(capBody uint32) (frame, error) {
	for {
		buf := c.inBuf[c.inLo:c.inHi]
		total, err := parseFrameHeader(buf, capBody)
		if err != nil {
			return frame{}, err
		}
		if total > 0 {
			f, err := decodeFrame(buf[:total])
			if err != nil {
				return frame{}, err
			}
			c.inLo += total
			if c.inLo == c.inHi {
				c.inLo, c.inHi = 0, 0
			}
			return f, nil
		}
		if err := c.readMoreV2(); err != nil {
			return frame{}, err
		}
	}
}

// readReply reads the next non-PUSH reply frame, demuxing PUSH
// frames to the push handler/queue (spec 9F).
func (c *Client) readReplyV221() (frame, error) {
	for {
		f, err := c.readRawFrame(c.hello.MaxFrameBody)
		if err != nil {
			return f, err
		}
		if f.typ != replyPush {
			return f, nil
		}
		c.deliverPush(f)
	}
}

func (c *Client) deliverPush(f frame) {
	p, err := decodePush(f, c.subs)
	if err != nil {
		c.pushDropped++
		return
	}
	if c.opts.OnPush != nil {
		c.opts.OnPush(p)
		return
	}
	if c.pushCh != nil {
		select {
		case c.pushCh <- p:
		default:
			c.pushDropped++
		}
		return
	}
	if len(c.pushQueue) < 1024 {
		c.pushQueue = append(c.pushQueue, p)
	} else {
		c.pushDropped++
	}
}

// Pushes returns queued pushes received while no OnPush handler /
// Subscribe channel was draining (bounded, drop-counted).
func (c *Client) Pushes() []Push {
	out := c.pushQueue
	c.pushQueue = nil
	return out
}

// PushDropped counts pushes dropped due to a full local queue.
func (c *Client) PushDropped() int64 { return c.pushDropped }

// Proto reports the negotiated protocol major version: 2 for
// v2.2.1 and HELLO 2 framing, 1 for the line protocol.
func (c *Client) Proto() int {
	if c.wire == wireV1 {
		return 1
	}
	return 2
}

// Wire reports the negotiated framing: "v2.2.1", "hello2", or "v1".
func (c *Client) Wire() string {
	switch c.wire {
	case wireV221:
		return "v2.2.1"
	case wireHello2:
		return "hello2"
	default:
		return "v1"
	}
}

// Hello returns negotiated v2 session info, nil on v1.
func (c *Client) Hello() *HelloInfo { return c.hello }

// ---- negotiation ----

var errTextReply = errors.New("beat: text reply to binary HELLO")

// tryBinaryHello sends the HELLO frame on the current transport.
// On success c.proto/hello are set. errTextReply means a line-protocol
// server answered; other errors are transport/protocol/server errors.
func (c *Client) tryBinaryHello() error {
	restore := c.setProbeDeadline(c.probeTimeout())
	defer restore()
	if err := c.writeAll(buildHelloRequest(c.opts, c.clientID)); err != nil {
		return wrapIO(err)
	}
	// Peek: a v1 server answers "-ERR ...\n" (our client_id contains
	// a '\n' byte so its line parser replies immediately instead of
	// waiting for a newline that may never come).
	for c.inHi-c.inLo < 1 {
		if err := c.readMoreV2(); err != nil {
			return wrapIO(err)
		}
	}
	if b := c.inBuf[c.inLo]; b == '-' || b == '+' {
		return errTextReply
	}
	frameBody, _, _ := c.opts.recvCaps()
	f, err := c.readRawFrame(frameBody)
	if err != nil {
		if Kind(err) == KindProtocol {
			return err
		}
		return wrapIO(err)
	}
	switch f.typ {
	case replyOK:
		h, err := parseHelloReply(f)
		if err != nil {
			return err
		}
		c.hello = h
		c.wire = wireV221
		return nil
	case replyError:
		return decodeErrorFrame(f)
	default:
		return clientErr(KindProtocol, NotExecuted, "unexpected HELLO reply type", ErrProtocol)
	}
}

// tryTextHello is the spec 6.1 entry on a fresh connection:
// "HELLO 2\n" followed by the binary HELLO frame. Servers that reply
// to the text line alone answer with a HELLO reply frame and then an
// ALREADY_NEGOTIATED error for the binary frame, which we consume.
func (c *Client) tryTextHello() error {
	restore := c.setProbeDeadline(c.probeTimeout())
	defer restore()
	buf := append([]byte("HELLO 2\n"), buildHelloRequest(c.opts, c.clientID)...)
	if err := c.writeAll(buf); err != nil {
		return wrapIO(err)
	}
	for c.inHi-c.inLo < 1 {
		if err := c.readMoreV2(); err != nil {
			return wrapIO(err)
		}
	}
	if b := c.inBuf[c.inLo]; b == '-' || b == '+' {
		return errTextReply
	}
	frameBody, _, _ := c.opts.recvCaps()
	f, err := c.readRawFrame(frameBody)
	if err != nil {
		if Kind(err) == KindProtocol {
			return err
		}
		return wrapIO(err)
	}
	if f.typ == replyError {
		return decodeErrorFrame(f)
	}
	if f.typ != replyOK {
		return clientErr(KindProtocol, NotExecuted, "unexpected HELLO reply type", ErrProtocol)
	}
	h, err := parseHelloReply(f)
	if err != nil {
		return err
	}
	c.hello = h
	c.wire = wireV221
	// Consume a possible ALREADY_NEGOTIATED error for the binary
	// frame (text-entry servers). Short peek; absence is fine.
	restore2 := c.setProbeDeadline(100 * time.Millisecond)
	f2, err := c.readRawFrame(frameBody)
	restore2()
	if err == nil && f2.typ == replyError {
		if e := decodeErrorFrame(f2); e.Code != CodeAlreadyNegotiated {
			// Unexpected, but negotiation succeeded; surface via
			// push-drop counter is wrong — keep it simple: the
			// stream is desynced, fail the connection.
			return clientErr(KindProtocol, NotExecuted, "unexpected frame after HELLO", ErrProtocol)
		}
	} else if err != nil && !isTimeoutErr(err) {
		return wrapIO(err)
	}
	return nil
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// negotiate runs after dial. redial replaces the transport with a
// fresh connection (used between negotiation attempts / fallback).
// Chain for Auto/V2: v2.2.1 binary HELLO, v2.2.1 text entry,
// HELLO 2 framing, v1. An auth token forbids fallback below
// v2.2.1 (downgrade protection).
func (c *Client) negotiate(ctx context.Context, redial func() error) error {
	switch c.opts.Protocol {
	case ProtocolV1:
		c.wire = wireV1
		return nil
	case ProtocolHello2:
		return c.hello2Handshake()
	}
	if c.clientID == ([16]byte{}) {
		if _, err := rand.Read(c.clientID[:]); err == nil {
			c.clientID[0] = '\n'
		}
	}
	noFallback := c.opts.Protocol == ProtocolV2Only || c.opts.AuthToken != ""
	err := c.tryBinaryHello()
	if err == nil {
		return c.afterHello()
	}
	if noFallback {
		var e *Error
		if errors.As(err, &e) && e.Code != CodeNone {
			return err
		}
		if Kind(err) == KindProtocol {
			return err
		}
	}
	if rerr := redial(); rerr != nil {
		if noFallback {
			return err
		}
		return rerr
	}
	err2 := c.tryTextHello()
	if err2 == nil {
		return c.afterHello()
	}
	if noFallback {
		if errors.Is(err2, errTextReply) {
			return &Error{Code: CodeVersion, State: NotExecuted, kind: KindServer,
				Message: "server does not speak protocol v2.2.1"}
		}
		return err2
	}
	// HELLO 2 interim framing, then v1.
	if rerr := redial(); rerr != nil {
		return rerr
	}
	if herr := c.hello2Handshake(); herr == nil {
		return nil
	}
	if rerr := redial(); rerr != nil {
		return rerr
	}
	c.wire = wireV1
	c.hello = nil
	return nil
}

// afterHello runs AUTH when required/configured (spec 23: token only
// over TLS unless explicitly allowed insecure).
func (c *Client) afterHello() error {
	if c.opts.AuthToken == "" {
		if c.hello.AuthRequired {
			return &Error{Code: CodeUnauthenticated, State: NotExecuted, kind: KindServer,
				Message: "server requires AUTH; set Options.AuthToken"}
		}
		return nil
	}
	if c.opts.TLS == nil && !c.opts.AllowInsecureAuth {
		return &Error{Code: CodeForbidden, State: NotExecuted, kind: KindTLS,
			Message: "refusing plaintext AUTH (set TLS or AllowInsecureAuth)"}
	}
	_, err := c.execV2([]Cmd{{kind: kindAuth, value: c.opts.AuthToken}}, false)
	return err
}

// Auth sends an AUTH token on a v2 connection (TLS required unless
// AllowInsecureAuth). Prefer Options.AuthToken at connect time.
func (c *Client) Auth(token string) error {
	if c.wire != wireV221 {
		return &Error{State: NotExecuted, Message: "AUTH requires v2", cause: ErrUnsupported, kind: KindProtocol}
	}
	if c.opts.TLS == nil && !c.opts.AllowInsecureAuth {
		return &Error{Code: CodeForbidden, State: NotExecuted, kind: KindTLS,
			Message: "refusing plaintext AUTH (set TLS or AllowInsecureAuth)"}
	}
	_, err := c.execV2([]Cmd{{kind: kindAuth, value: token}}, false)
	return err
}

// ---- command encoding / execution ----

func (c *Client) extsFor(cmd Cmd) ([]extTLV, error) {
	o := cmd.opts
	var exts []extTLV
	if o.Durability != DurabilityServerDefault {
		if !c.hello.HasFeature(FeatureDurabilityLevels) {
			return nil, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
				Message: "DURABILITY_LEVELS not negotiated"}
		}
		exts = append(exts, extTLV{0x01, []byte{byte(o.Durability.wire())}})
	}
	if o.Deadline > 0 {
		if !c.hello.HasFeature(FeatureDeadline) {
			return nil, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
				Message: "DEADLINE not negotiated"}
		}
		ms := o.Deadline.Milliseconds()
		if ms < 1 {
			ms = 1
		}
		if ms > 600000 {
			return nil, &Error{Code: CodeMalformed, State: NotExecuted, kind: KindProtocol,
				Message: "deadline over 600000ms cap"}
		}
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(ms))
		exts = append(exts, extTLV{0x02, append([]byte(nil), b[:]...)})
	}
	if len(o.IdempotencyKey) > 0 {
		if len(o.IdempotencyKey) != 16 {
			return nil, &Error{Code: CodeMalformed, State: NotExecuted, kind: KindProtocol,
				Message: "idempotency key must be 16 bytes"}
		}
		if !c.hello.HasFeature(FeatureIdempotency) {
			return nil, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
				Message: "IDEMPOTENCY not negotiated"}
		}
		exts = append(exts, extTLV{0x03, o.IdempotencyKey})
	}
	if len(o.TraceID) > 0 {
		if len(o.TraceID) != 16 {
			return nil, &Error{Code: CodeMalformed, State: NotExecuted, kind: KindProtocol,
				Message: "trace id must be 16 bytes"}
		}
		exts = append(exts, extTLV{0x04, o.TraceID})
	}
	return exts, nil
}

func memberArgs(member string) []byte {
	b := binary.LittleEndian.AppendUint16(nil, uint16(len(member)))
	return append(b, member...)
}

func i64Args(v int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return b[:]
}

// encodeCmdV2 appends one request frame for cmd. Validation happens
// here, before anything is sent (NOT_EXECUTED on failure).
func (c *Client) encodeCmdV2(dst []byte, cmd Cmd, id uint32, hasID bool) ([]byte, error) {
	exts, err := c.extsFor(cmd)
	if err != nil {
		return dst, err
	}
	flags := byte(0)
	if cmd.opts.Quiet {
		if !c.hello.HasFeature(FeatureQuiet) {
			return dst, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
				Message: "QUIET not negotiated"}
		}
		flags |= flagQuiet
	}
	key := []byte(cmd.key)
	checkKey := func() error {
		if len(key) == 0 || uint32(len(key)) > c.hello.MaxKey {
			return &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message: "key empty or over max_key", LimitName: "max_key",
				LimitValue: uint64(c.hello.MaxKey)}
		}
		return nil
	}
	checkValue := func(v string) error {
		if uint32(len(v)) > c.hello.MaxValueToServer {
			return &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message: "value over max_value", LimitName: "max_value",
				LimitValue: uint64(c.hello.MaxValueToServer)}
		}
		return nil
	}
	checkMember := func(m string) error {
		if len(m) > 65535 {
			return &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message: "member/field over 65535"}
		}
		return nil
	}
	value := cmd.value
	if cmd.hasRaw {
		value = cmd.raw
	}
	one := func(op byte, args []byte) ([]byte, error) {
		if err := checkKey(); err != nil {
			return dst, err
		}
		return appendFrame(dst, op, flags, key, args, id, hasID, exts), nil
	}
	switch cmd.kind {
	case kindPing:
		return appendFrame(dst, opPing, flags, nil, []byte(value), id, hasID, exts), nil
	case kindGet:
		return one(opGet, nil)
	case kindSet:
		if err := checkValue(value); err != nil {
			return dst, err
		}
		return one(opSet, []byte(value))
	case kindDel:
		return one(opDel, nil)
	case kindIncr:
		return one(opIncr, nil)
	case kindDecr:
		return one(opDecrBy, i64Args(1))
	case kindIncrBy:
		return one(opIncrBy, i64Args(cmd.num))
	case kindDecrBy:
		return one(opDecrBy, i64Args(cmd.num))
	case kindSetCtr:
		return one(opSetCtr, i64Args(cmd.num))
	case kindAddSet:
		if err := checkMember(cmd.value); err != nil {
			return dst, err
		}
		return one(opAddSet, memberArgs(cmd.value))
	case kindDelSet:
		if err := checkMember(cmd.value); err != nil {
			return dst, err
		}
		return one(opDelSet, memberArgs(cmd.value))
	case kindHasSet:
		if err := checkMember(cmd.value); err != nil {
			return dst, err
		}
		return one(opHasSet, memberArgs(cmd.value))
	case kindCard:
		return one(opCard, nil)
	case kindMembers:
		count := cmd.count
		if count == 0 {
			count = 10000
		}
		args := binary.LittleEndian.AppendUint64(nil, cmd.cursor)
		args = binary.LittleEndian.AppendUint32(args, count)
		return one(opMembers, args)
	case kindExpire:
		ttl := cmd.ttlMs
		if ttl == 0 {
			ttl = cmd.num * 1000 // Expire(seconds) constructor
		}
		return one(opExpire, i64Args(ttl))
	case kindTTL:
		return one(opTTL, nil)
	case kindSetEx:
		if err := checkValue(cmd.value); err != nil {
			return dst, err
		}
		return one(opSetEx, append(i64Args(cmd.ttlMs), cmd.value...))
	case kindAddSetEx:
		if err := checkMember(cmd.value); err != nil {
			return dst, err
		}
		return one(opAddSetEx, append(i64Args(cmd.ttlMs), memberArgs(cmd.value)...))
	case kindPublish:
		if uint32(len(value)) > c.hello.MaxPushPayload {
			return dst, &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message:   "publish payload over max_push_payload",
				LimitName: "max_push_payload", LimitValue: uint64(c.hello.MaxPushPayload)}
		}
		return one(opPublish, []byte(value))
	case kindSubscribe:
		return one(opSubscribe, nil)
	case kindPSubscribe:
		return one(opPSubscribe, nil)
	case kindUnsubscribe:
		if len(key) == 0 {
			return appendFrame(dst, opUnsubscribe, flags, nil, nil, id, hasID, exts), nil
		}
		return one(opUnsubscribe, nil)
	case kindChannels:
		pattern := cmd.key
		if pattern == "" {
			pattern = cmd.field // Channels() constructor
		}
		return appendFrame(dst, opChannels, flags, []byte(pattern), nil, id, hasID, exts), nil
	case kindStats:
		return appendFrame(dst, opStats, flags, nil, nil, id, hasID, exts), nil
	case kindAuth:
		if len(cmd.value) > 4096 {
			return dst, &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message: "auth token over 4096"}
		}
		return appendFrame(dst, opAuth, flags, nil, []byte(cmd.value), id, hasID, exts), nil
	case kindQuit:
		return appendFrame(dst, opQuit, flags, nil, nil, id, hasID, exts), nil
	case kindCancel:
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(cmd.num))
		return appendFrame(dst, opCancel, flags, nil, b[:], id, hasID, exts), nil
	case kindHSet:
		if err := checkMember(cmd.field); err != nil {
			return dst, err
		}
		if err := checkValue(value); err != nil {
			return dst, err
		}
		return one(opHSet, append(memberArgs(cmd.field), value...))
	case kindHGet:
		return one(opHGet, memberArgs(cmd.field))
	case kindHDel:
		return one(opHDel, memberArgs(cmd.field))
	case kindHGetAll:
		return one(opHGetAll, nil)
	case kindHLen:
		return one(opHLen, nil)
	case kindHIncrBy:
		return one(opHIncrBy, append(memberArgs(cmd.field), i64Args(cmd.num)...))
	case kindScan:
		args := binary.LittleEndian.AppendUint64(nil, cmd.cursor)
		args = binary.LittleEndian.AppendUint32(args, cmd.count)
		return appendFrame(dst, opScan, flags, key, args, id, hasID, exts), nil
	case kindMGet:
		if len(cmd.keys) == 0 || len(cmd.keys) > 10000 {
			return dst, &Error{Code: CodeMalformed, State: NotExecuted, kind: KindProtocol,
				Message: "MGET count 1..10000"}
		}
		args := binary.LittleEndian.AppendUint32(nil, uint32(len(cmd.keys)))
		for _, k := range cmd.keys {
			if len(k) == 0 || uint32(len(k)) > c.hello.MaxKey {
				return dst, &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
					Message: "MGET key over max_key"}
			}
			args = binary.LittleEndian.AppendUint16(args, uint16(len(k)))
			args = append(args, k...)
		}
		return appendFrame(dst, opMGet, flags, nil, args, id, hasID, exts), nil
	case kindMSet:
		if len(cmd.pairs) == 0 || len(cmd.pairs) > 10000 {
			return dst, &Error{Code: CodeMalformed, State: NotExecuted, kind: KindProtocol,
				Message: "MSET count 1..10000"}
		}
		args := binary.LittleEndian.AppendUint32(nil, uint32(len(cmd.pairs)))
		for _, p := range cmd.pairs {
			if len(p.Key) == 0 || uint32(len(p.Key)) > c.hello.MaxKey {
				return dst, &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
					Message: "MSET key over max_key"}
			}
			if err := checkValue(p.Value); err != nil {
				return dst, err
			}
			args = binary.LittleEndian.AppendUint16(args, uint16(len(p.Key)))
			args = append(args, p.Key...)
			args = binary.LittleEndian.AppendUint32(args, uint32(len(p.Value)))
			args = append(args, p.Value...)
		}
		return appendFrame(dst, opMSet, flags, nil, args, id, hasID, exts), nil
	}
	return dst, &Error{State: NotExecuted, Message: "unknown command kind", cause: ErrUnsupported, kind: KindProtocol}
}

// resultFromFrame converts a reply frame into a Result for cmd.
func resultFromFrame(cmd Cmd, f frame, r *Result) {
	*r = Result{DurabilityAchieved: -1}
	if f.extRaw != nil {
		f.scanReplyExt(r)
	}
	switch f.typ {
	case replyOK:
		r.Found = true
	case replyValue:
		r.Found = true
		// One copy: Bytes owns it, Value shares the backing
		// (treat Bytes as read-only when Value is also used).
		r.Bytes = append([]byte(nil), f.body...)
		if len(r.Bytes) > 0 {
			r.Value = unsafe.String(&r.Bytes[0], len(r.Bytes))
		}
	case replyNull:
		r.Found = false
	case replyInt:
		if len(f.body) != 8 {
			r.Err = clientErr(KindProtocol, MaybeCommitted, "INT reply len != 8", ErrProtocol)
			return
		}
		r.Total = int64(binary.LittleEndian.Uint64(f.body))
		r.Found = r.Total != 0
	case replyBool:
		if len(f.body) != 1 || f.body[0] > 1 {
			r.Err = clientErr(KindProtocol, MaybeCommitted, "BOOL reply malformed", ErrProtocol)
			return
		}
		r.Bool = f.body[0] == 1
		r.Found = r.Bool
	case replyArray:
		body := f.body
		if cmd.kind == kindMembers || cmd.kind == kindScan {
			if len(body) < 8 {
				r.Err = clientErr(KindProtocol, MaybeCommitted, "short cursor prefix", ErrProtocol)
				return
			}
			r.Cursor = binary.LittleEndian.Uint64(body)
			body = body[8:]
		}
		arr, err := decodeArray(body)
		if err != nil {
			r.Err = err
			return
		}
		r.Array = arr
		r.Found = true
		for _, v := range arr {
			r.Items = append(r.Items, string(v.Bytes))
		}
	case replyMap:
		m, err := decodeMap(f.body)
		if err != nil {
			r.Err = err
			return
		}
		r.Map = m
		r.Found = true
		for k, v := range m {
			r.Items = append(r.Items, k, string(v.Bytes))
		}
	case replyError:
		r.Err = decodeErrorFrame(f)
	default:
		r.Err = clientErr(KindProtocol, MaybeCommitted, "unexpected reply type", ErrProtocol)
	}
}

// fastEncodeSimple encodes common no-option commands without the
// general validation/extension path. Returns ok=false to fall back.
// id/hasID carry the mux correlation id (0/false elsewhere).
func (c *Client) fastEncodeSimple(dst []byte, cmd Cmd) ([]byte, bool) {
	return c.fastEncodeSimpleID(dst, cmd, 0, false)
}

func (c *Client) fastEncodeSimpleID(dst []byte, cmd Cmd, id uint32, hasID bool) ([]byte, bool) {
	h := c.hello
	value := cmd.value
	if cmd.hasRaw {
		value = cmd.raw
	}
	if cmd.kind == kindPing {
		if value != "" {
			return dst, false
		}
		return appendFrameHeader(dst, opPing, 0, 0, 0, id, hasID), true
	}
	if len(cmd.key) == 0 || uint32(len(cmd.key)) > h.MaxKey {
		return dst, false
	}
	key := cmd.key
	switch cmd.kind {
	case kindGet:
		return appendFrameStr(dst, opGet, 0, key, "", id, hasID), true
	case kindSet:
		if uint32(len(value)) > h.MaxValueToServer {
			return dst, false
		}
		return appendFrameStr(dst, opSet, 0, key, value, id, hasID), true
	case kindDel:
		return appendFrameStr(dst, opDel, 0, key, "", id, hasID), true
	case kindIncr:
		return appendFrameStr(dst, opIncr, 0, key, "", id, hasID), true
	case kindCard:
		return appendFrameStr(dst, opCard, 0, key, "", id, hasID), true
	case kindTTL:
		return appendFrameStr(dst, opTTL, 0, key, "", id, hasID), true
	case kindHGetAll:
		return appendFrameStr(dst, opHGetAll, 0, key, "", id, hasID), true
	case kindHLen:
		return appendFrameStr(dst, opHLen, 0, key, "", id, hasID), true
	case kindSubscribe:
		return appendFrameStr(dst, opSubscribe, 0, key, "", id, hasID), true
	case kindPSubscribe:
		return appendFrameStr(dst, opPSubscribe, 0, key, "", id, hasID), true
	case kindPublish:
		if uint32(len(value)) > h.MaxPushPayload {
			return dst, false
		}
		return appendFrameStr(dst, opPublish, 0, key, value, id, hasID), true
	case kindIncrBy, kindDecrBy, kindSetCtr, kindExpire:
		op := byte(opIncrBy)
		num := cmd.num
		switch cmd.kind {
		case kindDecrBy:
			op = opDecrBy
		case kindSetCtr:
			op = opSetCtr
		case kindExpire:
			op = opExpire
			if cmd.ttlMs != 0 {
				num = cmd.ttlMs
			} else {
				num = cmd.num * 1000
			}
		}
		dst = appendFrameHeader(dst, op, 0, len(key), len(key)+8, id, hasID)
		dst = append(dst, key...)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(num))
		return append(dst, b[:]...), true
	case kindDecr:
		dst = appendFrameHeader(dst, opDecrBy, 0, len(key), len(key)+8, id, hasID)
		dst = append(dst, key...)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], 1)
		return append(dst, b[:]...), true
	case kindAddSet, kindDelSet, kindHasSet, kindHGet, kindHDel:
		member := cmd.value
		op := byte(opAddSet)
		switch cmd.kind {
		case kindDelSet:
			op = opDelSet
		case kindHasSet:
			op = opHasSet
		case kindHGet:
			op, member = opHGet, cmd.field
		case kindHDel:
			op, member = opHDel, cmd.field
		}
		if len(member) > 65535 {
			return dst, false
		}
		dst = appendFrameHeader(dst, op, 0, len(key), len(key)+2+len(member), id, hasID)
		dst = append(dst, key...)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(member)))
		return append(dst, member...), true
	case kindHSet:
		if len(cmd.field) > 65535 || uint32(len(value)) > h.MaxValueToServer {
			return dst, false
		}
		dst = appendFrameHeader(dst, opHSet, 0, len(key), len(key)+2+len(cmd.field)+len(value), id, hasID)
		dst = append(dst, key...)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(cmd.field)))
		dst = append(dst, cmd.field...)
		return append(dst, value...), true
	}
	return dst, false
}

// execV2 pipelines cmds in one write and reads replies in order
// (FIFO; no correlation ids on this path). QUIET cmds get a Result
// with Err=nil once flushed — that means sent, not applied.
// envelope=true wraps the cmds in one BATCH frame instead.
func (c *Client) execV2(cmds []Cmd, envelope bool) ([]Result, error) {
	return c.execV2Into(cmds, make([]Result, len(cmds)), envelope)
}

func noOpts(cmd Cmd) bool {
	o := cmd.opts
	return o.Durability == DurabilityServerDefault && !o.Quiet &&
		o.Deadline == 0 && len(o.IdempotencyKey) == 0 && len(o.TraceID) == 0
}

// encodeCmdsV2 appends the wire bytes for cmds (one frame each, or
// one BATCH envelope frame) to dst. Validation happens here, before
// anything is sent.
func (c *Client) encodeCmdsV2(dst []byte, cmds []Cmd, envelope bool) ([]byte, error) {
	if envelope && !c.hello.HasFeature(FeatureBatch) {
		return dst, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
			Message: "BATCH not negotiated"}
	}
	hdrAt := -1
	if envelope {
		hdrAt = len(dst)
		dst = append(dst, opBatch, flagBatch, 0, 0, 0, 0, 0, 0)
	}
	var err error
	for _, cmd := range cmds {
		if noOpts(cmd) {
			if nb, ok := c.fastEncodeSimple(dst, cmd); ok {
				dst = nb
				continue
			}
		}
		dst, err = c.encodeCmdV2(dst, cmd, 0, false)
		if err != nil {
			return dst, err
		}
	}
	if envelope {
		bodyLen := len(dst) - hdrAt - 8
		if uint32(bodyLen) > c.hello.MaxFrameBodyToServer {
			return dst, &Error{Code: CodeTooLarge, State: NotExecuted, kind: KindProtocol,
				Message: "batch over max_frame_body", LimitName: "max_frame_body",
				LimitValue: uint64(c.hello.MaxFrameBodyToServer)}
		}
		binary.LittleEndian.PutUint32(dst[hdrAt+4:], uint32(bodyLen))
	}
	return dst, nil
}

func (c *Client) execV2Into(cmds []Cmd, results []Result, envelope bool) ([]Result, error) {
	return c.execV2Mode(cmds, results, envelope, false)
}

// execV2Mode is execV2Into with borrowed=true for arena-backed
// results that alias client scratch (valid until the next op).
func (c *Client) execV2Mode(cmds []Cmd, results []Result, envelope, borrowed bool) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	// Prepared-pipeline cache: a repeated command sequence reuses
	// its encoded bytes (already validated), like the raw client's
	// prebuilt frames. One slot per shape (pipeline / envelope).
	cacheCmds, cacheFrame := &c.pipe221Cmds, &c.pipe221Frame
	if envelope {
		cacheCmds, cacheFrame = &c.batch221Cmds, &c.batch221Frame
	}
	if len(cmds) >= 2 && cmdsEqual(*cacheCmds, cmds) {
		return c.execEncodedV2(cmds, *cacheFrame, envelope, results, borrowed)
	}
	buf, err := c.encodeCmdsV2(c.wbuf[:0], cmds, envelope)
	c.wbuf = buf
	if err != nil {
		return nil, err
	}
	if len(cmds) >= 2 {
		*cacheCmds = append((*cacheCmds)[:0], cmds...)
		*cacheFrame = append((*cacheFrame)[:0], buf...)
	}
	return c.execEncodedV2(cmds, buf, envelope, results, borrowed)
}

// pendingVal locates one arena-backed VALUE result for fixup after
// the arena stops growing.
type pendingVal struct{ idx, off, ln int }

// valArena collects VALUE bodies into one backing array: one
// allocation per pipeline (owned) or zero (borrowed client scratch).
type valArena struct {
	buf     []byte
	pending []pendingVal
}

func (a *valArena) add(idx int, body []byte) {
	a.pending = append(a.pending, pendingVal{idx, len(a.buf), len(body)})
	a.buf = append(a.buf, body...)
}

func (a *valArena) fixup(results []Result) {
	for _, p := range a.pending {
		b := a.buf[p.off : p.off+p.ln]
		results[p.idx].Bytes = b
		if len(b) > 0 {
			results[p.idx].Value = unsafe.String(&b[0], len(b))
		}
	}
}

// execEncodedV2 writes pre-encoded wire bytes and reads the replies.
func (c *Client) execEncodedV2(cmds []Cmd, buf []byte, envelope bool, results []Result, borrowed bool) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if cap(results) < len(cmds) {
		results = make([]Result, len(cmds))
	} else {
		results = results[:len(cmds)]
	}
	c.refreshDeadline()
	if err := c.writeAll(buf); err != nil {
		c.closed = true
		// Flushed-or-not is unknown once write starts: MAYBE_COMMITTED
		// for the batch as a whole. Callers must not auto-retry.
		return nil, clientErr(Kind(err), MaybeCommitted, "write failed", wrapIO(err))
	}
	var arena valArena
	arena.pending = c.pending[:0]
	if borrowed {
		// Values alias the read buffer in place (no copy);
		// noCompact keeps later reads from overwriting them
		// during this execution. Previous borrowed results are
		// dead by contract now, so compacting first is safe and
		// keeps the buffer from rotating every few rounds.
		if c.inLo > 0 {
			c.inHi = copy(c.inBuf, c.inBuf[c.inLo:c.inHi])
			c.inLo = 0
		}
		c.noCompact = true
		defer func() { c.noCompact = false }()
	} else if len(cmds) > 1 {
		// One arena allocation for all pipeline values instead of
		// one copy allocation per result.
		arena.buf = make([]byte, 0, min(len(cmds)*32, 65536))
	}
	defer func() {
		c.pending = arena.pending
	}()
	if envelope {
		return c.readBatchReply(cmds, results, &arena, borrowed)
	}
	for i, cmd := range cmds {
		if cmd.opts.Quiet {
			results[i] = Result{DurabilityAchieved: -1}
			continue
		}
		// Fast decode: a complete simple reply already buffered
		// is scanned in place (no frame struct, no call layers).
		// Anything else (PUSH, ERROR, ARRAY/MAP, partial, HAS_ID,
		// malformed) falls through to the general path, which
		// re-reads the same bytes and validates fully.
		if c.inHi-c.inLo >= 8 {
			buf := c.inBuf[c.inLo:c.inHi]
			typ, flags := buf[0], buf[1]
			bodyLen := int(binary.LittleEndian.Uint32(buf[4:8]))
			if flags&0xEB == 0 && uint32(bodyLen) <= c.hello.MaxFrameBody && // no QUIET/HAS_ID/reserved
				8+bodyLen <= len(buf) && typ <= replyNull {
				body := buf[8 : 8+bodyLen]
				r := &results[i]
				*r = Result{DurabilityAchieved: -1}
				ok := true
				if flags&flagHasExt != 0 {
					if len(body) < 2 {
						ok = false
					} else {
						extLen := int(binary.LittleEndian.Uint16(body))
						if extLen < 2 || extLen > len(body) {
							ok = false
						} else {
							fr := frame{extRaw: body[:extLen]}
							fr.scanReplyExt(r)
							body = body[extLen:]
						}
					}
				}
				if ok {
					switch typ {
					case replyOK:
						r.Found = true
					case replyValue:
						if borrowed {
							r.Found = true
							r.Bytes = body
							if len(body) > 0 {
								r.Value = unsafe.String(&body[0], len(body))
							}
						} else if len(cmds) > 1 {
							r.Found = true
							arena.add(i, body)
						} else {
							ok = false // single owned copy: general path
						}
					case replyInt:
						if len(body) != 8 {
							ok = false
						} else {
							r.Total = int64(binary.LittleEndian.Uint64(body))
							r.Found = r.Total != 0
						}
					case replyBool:
						if len(body) != 1 || body[0] > 1 {
							ok = false
						} else {
							r.Bool = body[0] == 1
							r.Found = r.Bool
						}
					case replyNull:
					}
				}
				if ok {
					c.inLo += 8 + bodyLen
					if c.inLo == c.inHi {
						c.inLo, c.inHi = 0, 0
					}
					continue
				}
			}
		}
		f, err := c.readReplyV221()
		if err != nil {
			c.closed = true
			arena.fixup(results)
			return results[:i], clientErr(Kind(err), MaybeCommitted, "read failed", wrapIO(err))
		}
		if f.typ == replyValue && (len(cmds) > 1 || borrowed) {
			results[i] = Result{DurabilityAchieved: -1, Found: true}
			if f.extRaw != nil {
				f.scanReplyExt(&results[i])
			}
			if borrowed {
				results[i].Bytes = f.body
				if len(f.body) > 0 {
					results[i].Value = unsafe.String(&f.body[0], len(f.body))
				}
			} else {
				arena.add(i, f.body)
			}
			continue
		}
		resultFromFrame(cmd, f, &results[i])
		if results[i].Err != nil && Kind(results[i].Err) == KindProtocol {
			c.closed = true
			arena.fixup(results)
			return results[:i+1], results[i].Err
		}
	}
	arena.fixup(results)
	return results, nil
}

// readBatchReply reassembles BATCH_REPLY slots across MORE frames.
func (c *Client) readBatchReply(cmds []Cmd, results []Result, arena *valArena, borrowed bool) ([]Result, error) {
	// Fast path: no quiet cmds -> slot index is the result index,
	// no index list built. Slot fills overwrite results fully, so
	// only quiet results need pre-zeroing.
	anyQuiet := false
	for _, cmd := range cmds {
		if cmd.opts.Quiet {
			anyQuiet = true
			break
		}
	}
	var nonQuiet []int
	nSlots := len(cmds)
	if anyQuiet {
		nonQuiet = c.nonQuiet[:0]
		for i, cmd := range cmds {
			if cmd.opts.Quiet {
				results[i] = Result{DurabilityAchieved: -1}
			} else {
				nonQuiet = append(nonQuiet, i)
			}
		}
		defer func() { c.nonQuiet = nonQuiet }()
		nSlots = len(nonQuiet)
	}
	slotIndex := func(slot int) int {
		if anyQuiet {
			return nonQuiet[slot]
		}
		return slot
	}
	slot := 0
	for {
		f, err := c.readReplyV221()
		if err != nil {
			c.closed = true
			arena.fixup(results)
			return results, clientErr(Kind(err), MaybeCommitted, "batch read failed", wrapIO(err))
		}
		if f.typ == replyError {
			// Envelope-level error: whole batch outcome per state.
			e := decodeErrorFrame(f)
			for slot := 0; slot < nSlots; slot++ {
				results[slotIndex(slot)] = Result{DurabilityAchieved: -1, Err: e}
			}
			return results, nil
		}
		if f.typ != replyBatchReply {
			c.closed = true
			return results, clientErr(KindProtocol, MaybeCommitted, "expected BATCH_REPLY", ErrProtocol)
		}
		envDur := -1
		if v, ok := f.extVal(0x41); ok && len(v) == 1 {
			envDur = int(v[0])
		}
		body := f.body
		for len(body) > 0 {
			// Fast slot scan: simple slot types inline; anything
			// else falls through to full validation below.
			if len(body) >= 8 && slot < nSlots {
				typ, flags := body[0], body[1]
				bodyLen := int(binary.LittleEndian.Uint32(body[4:8]))
				if flags&0xEB == 0 && typ <= replyNull &&
					uint32(bodyLen) <= c.hello.MaxFrameBody && 8+bodyLen <= len(body) {
					sb := body[8 : 8+bodyLen]
					i := slotIndex(slot)
					r := &results[i]
					*r = Result{DurabilityAchieved: envDur}
					ok := true
					if flags&flagHasExt != 0 {
						if len(sb) < 2 {
							ok = false
						} else if extLen := int(binary.LittleEndian.Uint16(sb)); extLen < 2 || extLen > len(sb) {
							ok = false
						} else {
							fr := frame{extRaw: sb[:extLen]}
							fr.scanReplyExt(r)
							if r.DurabilityAchieved < 0 {
								r.DurabilityAchieved = envDur
							}
							sb = sb[extLen:]
						}
					}
					if ok {
						switch typ {
						case replyOK:
							r.Found = true
						case replyValue:
							r.Found = true
							if borrowed {
								r.Bytes = sb
								if len(sb) > 0 {
									r.Value = unsafe.String(&sb[0], len(sb))
								}
							} else {
								arena.add(i, sb)
							}
						case replyInt:
							if len(sb) != 8 {
								ok = false
							} else {
								r.Total = int64(binary.LittleEndian.Uint64(sb))
								r.Found = r.Total != 0
							}
						case replyBool:
							if len(sb) != 1 || sb[0] > 1 {
								ok = false
							} else {
								r.Bool = sb[0] == 1
								r.Found = r.Bool
							}
						case replyNull:
						}
					}
					if ok {
						body = body[8+bodyLen:]
						slot++
						continue
					}
				}
			}
			total, err := parseFrameHeader(body, c.hello.MaxFrameBody)
			if err != nil || total == 0 || total > len(body) {
				c.closed = true
				arena.fixup(results)
				return results, clientErr(KindProtocol, MaybeCommitted, "batch slot tiling mismatch", ErrProtocol)
			}
			sf, err := decodeFrame(body[:total])
			if err != nil {
				c.closed = true
				arena.fixup(results)
				return results, err
			}
			body = body[total:]
			if slot >= nSlots {
				c.closed = true
				arena.fixup(results)
				return results, clientErr(KindProtocol, MaybeCommitted, "too many batch slots", ErrProtocol)
			}
			i := slotIndex(slot)
			slot++
			if sf.typ == replyValue {
				results[i] = Result{DurabilityAchieved: envDur, Found: true}
				if sf.extRaw != nil {
					sf.scanReplyExt(&results[i])
					if results[i].DurabilityAchieved < 0 {
						results[i].DurabilityAchieved = envDur
					}
				}
				if borrowed {
					results[i].Bytes = sf.body
					if len(sf.body) > 0 {
						results[i].Value = unsafe.String(&sf.body[0], len(sf.body))
					}
				} else {
					arena.add(i, sf.body)
				}
				continue
			}
			resultFromFrame(cmds[i], sf, &results[i])
			if results[i].DurabilityAchieved < 0 {
				results[i].DurabilityAchieved = envDur
			}
		}
		if f.flags&flagMore == 0 {
			break
		}
	}
	arena.fixup(results)
	if slot != nSlots {
		c.closed = true
		return results, clientErr(KindProtocol, MaybeCommitted, "batch slot count mismatch", ErrProtocol)
	}
	return results, nil
}

// BatchEnvelope sends cmds as one BATCH frame (one WAL group-commit
// barrier server-side; NOT a transaction — partial failure is
// reported per slot, spec 9A). On v1 it degrades to Pipeline.
func (c *Client) BatchEnvelope(cmds []Cmd) ([]Result, error) {
	if c.wire != wireV221 {
		return c.Pipeline(cmds)
	}
	return c.execV2(cmds, true)
}

// ---- typed v2 operations (work on v2; v1 where a line form exists) ----

func (c *Client) one2(cmd Cmd) (Result, error) {
	if c.wire == wireV221 {
		res, err := c.execV2([]Cmd{cmd}, false)
		if err != nil {
			return Result{}, err
		}
		return res[0], res[0].Err
	}
	// v1: route through Pipeline (appendCmd maps or rejects).
	res, err := c.Pipeline([]Cmd{cmd})
	if err != nil {
		return Result{}, err
	}
	return res[0], res[0].Err
}

// WithOptions returns a copy of cmd carrying per-op options.
func (cmd Cmd) WithOptions(o OpOptions) Cmd { cmd.opts = o; return cmd }

// Quiet marks cmd fire-and-forget (W-class/PUBLISH only).
func (cmd Cmd) Quiet() Cmd { cmd.opts.Quiet = true; return cmd }

func (c *Client) PingPayload(payload []byte) ([]byte, error) {
	r, err := c.one2(Cmd{kind: kindPing, value: string(payload)})
	return r.Bytes, err
}

func (c *Client) DecrBy(key string, delta int64) (int64, error) {
	r, err := c.one2(DecrBy(key, delta))
	return r.Total, err
}

func (c *Client) SetCtr(key string, value int64) error {
	_, err := c.one2(SetCtr(key, value))
	return err
}

// DelSet returns 1 if the member was present.

// Members pages a set: pass cursor 0 first, then Result.Cursor until
// it returns 0. count is a maximum page size (1..10000).

// Expire sets a TTL in milliseconds (v2) — on v1 it rounds up to
// whole seconds. Returns false when the key does not exist.

// TTL returns remaining TTL; -1 = no expiry, -2 = no such key
// (as durations: -1ms / -2ms sentinels on v2; v1 seconds scaled).

func (c *Client) SetEx(key, value string, ttl time.Duration) error {
	_, err := c.one2(SetEx(key, value, ttl.Milliseconds()))
	return err
}

func (c *Client) AddSetEx(key, member string, ttl time.Duration) error {
	_, err := c.one2(AddSetEx(key, member, ttl.Milliseconds()))
	return err
}

// PublishBytes publishes a binary payload (v2.2.1 / HELLO 2).
func (c *Client) PublishBytes(channel string, payload []byte) (int64, error) {
	r, err := c.one2(PublishBytes(channel, payload))
	return r.Total, err
}

// PublishQuiet is fire-and-forget publish: nil error means flushed,
// not delivered.
func (c *Client) PublishQuiet(channel string, payload []byte) error {
	_, err := c.one2(PublishBytes(channel, payload).Quiet())
	return err
}

// SetQuiet is a fire-and-forget SET. Completion is only proven by a
// later non-quiet op on this connection completing (spec 9B), and
// success of the write itself is never reported. Never auto-retry.
func (c *Client) SetQuiet(key, value string) error {
	_, err := c.one2(Set(key, value).Quiet())
	return err
}

func (c *Client) Stats() (map[string]Value, error) {
	r, err := c.one2(Stats())
	return r.Map, err
}

// Cancel best-effort cancels an in-flight correlation id on this
// connection (MuxClient ids). Returns true if the target was dropped
// before execution (its waiter gets CANCELLED NOT_EXECUTED).
func (c *Client) Cancel(id uint32) (bool, error) {
	r, err := c.one2(Cancel(id))
	return r.Total != 0, err
}

// HGetAllResult is HGetAll with typed v2.2.1 values.
func (c *Client) HGetAllResult(key string) (map[string]Value, error) {
	r, err := c.one2(HGetAll(key))
	return r.Map, err
}

// Scan pages keys by prefix (ADMIN scope when auth is on).
func (c *Client) Scan(prefix string, cursor uint64, count uint32) (Result, error) {
	return c.one2(Scan(prefix, cursor, count))
}

// MGet reads many keys in one frame. Not a cross-shard snapshot.
func (c *Client) MGet(keys ...string) ([]Value, error) {
	r, err := c.one2(MGet(keys...))
	return r.Array, err
}

// MSet writes many keys in one frame. Not atomic: partial outcomes
// return *Error with State=ExecutedPartial and an outcome bitmap.
func (c *Client) MSet(pairs ...Pair) (int64, error) {
	r, err := c.one2(MSet(pairs...))
	return r.Total, err
}

// ---- subscriptions ----

// Subscribe registers an exact-channel subscription on this
// connection and returns a channel of pushes (buffered 256; overflow
// drops are counted by PushDropped). Pushes also arrive interleaved
// with replies and are demuxed automatically. If Options.OnPush is
// set it takes precedence over the channel. On Reconnect the SDK
// resubscribes automatically. v1 connections: not supported (use a
// dedicated v2 connection); returns ErrUnsupported.
func (c *Client) Subscribe(channel string) (<-chan Push, error) {
	if c.wire != wireV221 {
		return nil, &Error{State: NotExecuted, Message: "subscribe requires v2", cause: ErrUnsupported, kind: KindProtocol}
	}
	if c.pushCh == nil {
		c.pushCh = make(chan Push, 256)
	}
	if _, err := c.one2(SubscribeCmd(channel)); err != nil {
		return nil, err
	}
	c.subs = appendUnique(c.subs, sub{channel: channel})
	return c.pushCh, nil
}

// PSubscribe is Subscribe with a glob pattern.
func (c *Client) PSubscribe(pattern string) (<-chan Push, error) {
	if c.wire != wireV221 {
		return nil, &Error{State: NotExecuted, Message: "psubscribe requires v2", cause: ErrUnsupported, kind: KindProtocol}
	}
	if c.pushCh == nil {
		c.pushCh = make(chan Push, 256)
	}
	if _, err := c.one2(PSubscribeCmd(pattern)); err != nil {
		return nil, err
	}
	c.subs = appendUnique(c.subs, sub{channel: pattern, pattern: true})
	return c.pushCh, nil
}

// Unsubscribe removes one subscription ("" = all). After the ack, no
// further pushes for it arrive on this connection (spec 9F).
func (c *Client) Unsubscribe(channel string) error {
	if c.wire != wireV221 {
		return &Error{State: NotExecuted, Message: "unsubscribe requires v2", cause: ErrUnsupported, kind: KindProtocol}
	}
	if _, err := c.one2(UnsubscribeCmd(channel)); err != nil {
		return err
	}
	if channel == "" {
		c.subs = nil
	} else {
		out := c.subs[:0]
		for _, s := range c.subs {
			if s.channel != channel {
				out = append(out, s)
			}
		}
		c.subs = out
	}
	return nil
}

type sub struct {
	channel string
	pattern bool
}

func appendUnique(subs []sub, s sub) []sub {
	for _, x := range subs {
		if x == s {
			return subs
		}
	}
	return append(subs, s)
}

// resubscribe replays stored subscriptions after Reconnect.
func (c *Client) resubscribe() error {
	if c.wire != wireV221 {
		return nil
	}
	for _, s := range c.subs {
		cmd := SubscribeCmd(s.channel)
		if s.pattern {
			cmd = PSubscribeCmd(s.channel)
		}
		if _, err := c.one2(cmd); err != nil {
			return err
		}
	}
	return nil
}
