package beat

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"
)

// Pub/sub subscription: a dedicated connection (always the
// netpoller path — long-lived, mostly idle) receiving deliveries
// on a channel. Cross-node delivery is at-most-once; pattern
// subscriptions deliver the concrete channel name. One copy per
// subscription even if exact+pattern both match is a server
// guarantee per connection; each Subscribe call is its own
// connection.

// Message is one pub/sub delivery. Message is binary-safe when
// the subscription negotiated Protocol 2.
type Message struct {
	Channel string
	Message []byte
}

// Subscription is a live SUBSCRIBE/PSUBSCRIBE connection.
type Subscription struct {
	client  *Client
	channel string
	pattern bool
	msgs    chan Message
	errCh   chan error
	done    chan struct{}
	once    sync.Once
}

// Subscribe dials addr and subscribes to channel (exact), or to
// a glob pattern when pattern is true (PSUBSCRIBE). Deliveries
// arrive on Messages(); the channel closes when the subscription
// ends (Close, server close, or IO error — see Err).
func Subscribe(ctx context.Context, addr string, opts Options, channel string, pattern bool) (*Subscription, error) {
	if !validToken(channel) {
		return nil, ErrInvalidToken
	}
	opts.NoFastPath = true // long-lived idle conn: netpoller
	opts.ForceFastPath = false
	s := &Subscription{
		channel: channel,
		pattern: pattern,
		msgs:    make(chan Message, 64),
		errCh:   make(chan error, 1),
		done:    make(chan struct{}),
	}
	// Deliver straight to Messages(): no intermediate queue hop.
	// Blocking here is backpressure on the reader goroutine. A
	// user OnPush handler still runs (after the Messages send).
	userOnPush := opts.OnPush
	opts.OnPush = func(p Push) {
		select {
		case s.msgs <- Message{Channel: p.Channel, Message: p.Payload}:
		case <-s.done:
			return
		}
		if userOnPush != nil {
			userOnPush(p)
		}
	}
	c, err := ConnectContext(ctx, addr, opts)
	if err != nil {
		return nil, err
	}
	verb := "SUBSCRIBE"
	if pattern {
		verb = "PSUBSCRIBE"
	}
	s.client = c
	c.refreshDeadline()
	if c.wire == wireV221 {
		var err error
		if pattern {
			_, err = c.PSubscribe(channel)
		} else {
			_, err = c.Subscribe(channel)
		}
		if err != nil {
			_ = c.closeTransport()
			return nil, err
		}
		// No per-read deadline on a subscription: idle is normal.
		if c.conn != nil {
			_ = c.conn.SetDeadline(time.Time{})
		}
		// Dedicated reader: pushes demux to OnPush as they arrive,
		// not only when some other op reads a reply.
		go s.readLoopV221()
		return s, nil
	}
	if c.v2 {
		frame := encodeSubFrame(verb, channel)
		if err := c.writeAll(frame); err != nil {
			_ = c.closeTransport()
			return nil, wrapIO(err)
		}
		// Ack is a + frame ("OK <n>"); deliveries are ! frames.
		ack, err := s.readFrame()
		if err != nil {
			_ = c.closeTransport()
			return nil, err
		}
		if ack.typ == '-' {
			_ = c.closeTransport()
			return nil, ack.err
		}
		if ack.typ != '+' {
			_ = c.closeTransport()
			return nil, ErrProtocol
		}
	} else {
		if err := c.writeAll([]byte(verb + " " + channel + "\n")); err != nil {
			_ = c.closeTransport()
			return nil, wrapIO(err)
		}
		line, err := c.readLine()
		if err != nil {
			_ = c.closeTransport()
			return nil, wrapIO(err)
		}
		if len(line) == 0 || line[0] != '+' {
			_ = c.closeTransport()
			if res := parseReply(kindPing, line); res.Err != nil {
				return nil, res.Err
			}
			return nil, ErrProtocol
		}
	}
	// No per-read deadline on a subscription: idle is normal.
	if c.conn != nil {
		_ = c.conn.SetDeadline(time.Time{})
	}
	go s.readLoop()
	return s, nil
}

// Messages returns the delivery channel (closed at end).
func (s *Subscription) Messages() <-chan Message { return s.msgs }

// Err returns the terminal error after Messages closes, or nil
// for a clean Close.
func (s *Subscription) Err() error {
	select {
	case err := <-s.errCh:
		return err
	default:
		return nil
	}
}

// Close unsubscribes best-effort and closes the connection.
func (s *Subscription) Close() error {
	var err error
	s.once.Do(func() {
		close(s.done)
		verb := "UNSUBSCRIBE"
		if s.pattern {
			verb = "PUNSUBSCRIBE"
		}
		c := s.client
		if c.wire == wireV221 {
			// Reader goroutine owns the client; close only the
			// socket (concurrent-safe) so its read fails and it
			// exits, without mutating client fields under it.
			if c.conn != nil {
				err = c.conn.Close()
			} else {
				err = c.closeTransport()
			}
			return
		}
		if c.v2 {
			_ = c.writeAll(encodeSubFrame(verb, s.channel))
		} else {
			_ = c.writeAll([]byte(verb + " " + s.channel + "\n"))
		}
		err = c.closeTransport()
	})
	return err
}

type subFrame struct {
	typ byte
	msg Message
	err error
}

// readLoopV221 demuxes PUSH frames to OnPush until the transport
// dies or Close shuts it down.
func (s *Subscription) readLoopV221() {
	defer close(s.msgs)
	c := s.client
	for {
		f, err := c.readRawFrame(c.hello.MaxFrameBody)
		if err != nil {
			select {
			case <-s.done:
			default:
				s.errCh <- wrapIO(err)
			}
			return
		}
		if f.typ == replyPush {
			c.deliverPush(f)
			continue
		}
		if f.typ == replyError {
			select {
			case <-s.done:
			default:
				s.errCh <- decodeErrorFrame(f)
			}
			return
		}
		// Unsolicited non-push frame: framing keeps us in sync; drop.
	}
}

func (s *Subscription) readFrame() (subFrame, error) {
	c := s.client
	var hdr [4]byte
	if err := c.readFull(hdr[:]); err != nil {
		return subFrame{}, wrapIO(err)
	}
	ln := binary.BigEndian.Uint32(hdr[:])
	if ln == 0 || ln > 268435456 {
		return subFrame{}, ErrProtocol
	}
	payload := make([]byte, ln)
	if err := c.readFull(payload); err != nil {
		return subFrame{}, wrapIO(err)
	}
	typ := payload[0]
	body := payload[1:]
	switch typ {
	case '!':
		if len(body) < 8 {
			return subFrame{}, ErrProtocol
		}
		clen := int(binary.BigEndian.Uint32(body))
		if clen < 0 || 4+clen+4 > len(body) {
			return subFrame{}, ErrProtocol
		}
		chanName := string(body[4 : 4+clen])
		mlen := int(binary.BigEndian.Uint32(body[4+clen:]))
		if mlen < 0 || 4+clen+4+mlen != len(body) {
			return subFrame{}, ErrProtocol
		}
		msg := make([]byte, mlen)
		copy(msg, body[4+clen+4:])
		return subFrame{typ: typ, msg: Message{Channel: chanName, Message: msg}}, nil
	case '-':
		text := string(body)
		if len(text) > 4 && text[:4] == "ERR " {
			text = text[4:]
		}
		return subFrame{typ: typ, err: &ServerError{Message: text}}, nil
	default:
		return subFrame{typ: typ}, nil
	}
}

func (s *Subscription) readLoop() {
	defer close(s.msgs)
	c := s.client
	for {
		var m Message
		if c.v2 {
			f, err := s.readFrame()
			if err != nil {
				s.finish(err)
				return
			}
			if f.typ == '-' {
				s.finish(f.err)
				return
			}
			if f.typ != '!' {
				continue // stray ack (unsubscribe reply)
			}
			m = f.msg
		} else {
			line, err := c.readLine()
			if err != nil {
				s.finish(wrapIO(err))
				return
			}
			// "! <channel> <message>"
			if len(line) < 2 || line[0] != '!' || line[1] != ' ' {
				if len(line) > 0 && line[0] == '-' {
					if res := parseReply(kindPing, line); res.Err != nil {
						s.finish(res.Err)
						return
					}
				}
				continue // +OK ack lines
			}
			rest := line[2:]
			sp := bytes.IndexByte(rest, ' ')
			if sp < 0 {
				s.finish(ErrProtocol)
				return
			}
			msg := make([]byte, len(rest)-sp-1)
			copy(msg, rest[sp+1:])
			m = Message{Channel: string(rest[:sp]), Message: msg}
		}
		select {
		case s.msgs <- m:
		case <-s.done:
			return
		}
	}
}

func (s *Subscription) finish(err error) {
	select {
	case <-s.done:
		// Clean Close: not an error.
	default:
		if err != nil && !errors.Is(err, ErrClosed) {
			select {
			case s.errCh <- err:
			default:
			}
		}
	}
}

// encodeSubFrame builds a HELLO 2 frame: verb + one token arg.
func encodeSubFrame(verb, arg string) []byte {
	payloadLen := 1 + 4 + len(verb) + 4 + len(arg)
	buf := make([]byte, 0, 4+payloadLen)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(payloadLen))
	buf = append(buf, hdr[:]...)
	buf = append(buf, 2)
	binary.BigEndian.PutUint32(hdr[:], uint32(len(verb)))
	buf = append(buf, hdr[:]...)
	buf = append(buf, verb...)
	binary.BigEndian.PutUint32(hdr[:], uint32(len(arg)))
	buf = append(buf, hdr[:]...)
	buf = append(buf, arg...)
	return buf
}
