package beat

import "unsafe"

// Prepared is a command sequence encoded once, executed many times:
// the SDK twin of a hand-written client's prebuilt frames. Encoding
// and validation happen at Prepare time (NOT_EXECUTED on failure,
// nothing sent); ExecPrepared is one write plus reply decode.
//
// A Prepared is tied to the wire framing it was prepared on
// (v2.2.1 / HELLO 2 / v1) and to the negotiated limits of the
// preparing client; execute it on a client with the same framing.
// It is safe to execute the same Prepared from different clients
// (one goroutine per client, as usual), never concurrently on one
// Client.
type Prepared struct {
	cmds     []Cmd
	frame    []byte
	envelope bool
	wire     wireKind
}

// Len returns the number of commands in the prepared sequence.
func (p *Prepared) Len() int { return len(p.cmds) }

// PreparePipeline encodes cmds as a pipeline (one frame per command,
// one write per execution).
func (c *Client) PreparePipeline(cmds []Cmd) (*Prepared, error) {
	return c.prepare(cmds, false)
}

// PrepareBatch encodes cmds as one BATCH envelope frame (v2.2.1;
// degrades to a pipeline on v1/HELLO 2, like BatchEnvelope). Not a
// transaction: per-slot results report partial failure.
func (c *Client) PrepareBatch(cmds []Cmd) (*Prepared, error) {
	return c.prepare(cmds, true)
}

func (c *Client) prepare(cmds []Cmd, envelope bool) (*Prepared, error) {
	if c.closed {
		return nil, ErrClosed
	}
	p := &Prepared{
		cmds:     append([]Cmd(nil), cmds...),
		envelope: envelope && c.wire == wireV221,
		wire:     c.wire,
	}
	var err error
	if c.wire == wireV221 {
		p.frame, err = c.encodeCmdsV2(nil, cmds, p.envelope)
	} else {
		for _, cmd := range cmds {
			p.frame, err = c.appendWire(p.frame, cmd)
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// ExecPrepared executes a prepared sequence, filling caller-owned
// results (like PipelineInto). Result values are owned by the
// caller and stay valid after later operations.
func (c *Client) ExecPrepared(p *Prepared, results []Result) ([]Result, error) {
	return c.execPrepared(p, results, false)
}

// ExecPreparedBorrowed is ExecPrepared with borrowed result values:
// VALUE results alias client scratch instead of a fresh arena, so
// execution allocates nothing for values. Borrowed Value/Bytes are
// valid only until the next operation on this Client — copy
// anything you keep. (On v1/HELLO 2 it behaves like ExecPrepared.)
func (c *Client) ExecPreparedBorrowed(p *Prepared, results []Result) ([]Result, error) {
	return c.execPrepared(p, results, true)
}

func (c *Client) execPrepared(p *Prepared, results []Result, borrowed bool) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if p.wire != c.wire {
		return nil, &Error{State: NotExecuted, kind: KindProtocol,
			Message: "prepared sequence framing does not match client", cause: ErrUnsupported}
	}
	if c.wire == wireV221 {
		return c.execEncodedV2(p.cmds, p.frame, p.envelope, results, borrowed)
	}
	if cap(results) < len(p.cmds) {
		results = make([]Result, len(p.cmds))
	} else {
		results = results[:len(p.cmds)]
	}
	c.refreshDeadline()
	if err := c.writeAll(p.frame); err != nil {
		c.closed = true
		return nil, wrapIO(err)
	}
	for i, cmd := range p.cmds {
		res, err := c.readReply(cmd.kind)
		if err != nil && res.Err == nil {
			c.closed = true
			return results[:i], wrapIO(err)
		}
		results[i] = res
	}
	return results, nil
}

// PipelineIntoBorrowed is PipelineInto with borrowed result values
// (see ExecPreparedBorrowed for the validity rule). A repeated
// command sequence also reuses its prepared encoding automatically.
func (c *Client) PipelineIntoBorrowed(cmds []Cmd, results []Result) ([]Result, error) {
	if c.wire == wireV221 {
		return c.execV2Mode(cmds, results, false, true)
	}
	return c.PipelineInto(cmds, results)
}

// GetView is Get with a borrowed value: no copy, the returned
// string aliases the client's read buffer and is valid only until
// the next operation on this Client. Copy it to keep it. On
// v1/HELLO 2 it behaves like Get.
func (c *Client) GetView(key string) (string, bool, error) {
	if c.wire != wireV221 {
		return c.Get(key)
	}
	if c.closed {
		return "", false, ErrClosed
	}
	cmd := Get(key)
	ent := &c.cache221[cmd.kind]
	if !ent.valid || !cmdEqual(ent.cmd, cmd) {
		// Populate the prepared-frame cache; this call's value is
		// an owned copy, which also satisfies the borrowed rule.
		return c.Get(key)
	}
	c.refreshDeadline()
	if err := c.writeAll(ent.frame); err != nil {
		c.closed = true
		return "", false, clientErr(Kind(err), MaybeCommitted, "write failed", wrapIO(err))
	}
	f, err := c.readReplyV221()
	if err != nil {
		c.closed = true
		return "", false, clientErr(Kind(err), MaybeCommitted, "read failed", wrapIO(err))
	}
	switch f.typ {
	case replyValue:
		if len(f.body) == 0 {
			return "", true, nil
		}
		return unsafe.String(&f.body[0], len(f.body)), true, nil
	case replyNull:
		return "", false, nil
	case replyError:
		return "", false, decodeErrorFrame(f)
	default:
		var r Result
		resultFromFrame(cmd, f, &r)
		return r.Value, r.Found, r.Err
	}
}
