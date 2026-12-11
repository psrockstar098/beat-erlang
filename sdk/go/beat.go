// Package beat is the Go client SDK for the beat-erlang protocol.
// Design: docs/sdk.md in the repo root. Pure Go, no cgo.
//
// One connection per Client; a Client is not safe for concurrent use
// (use one per goroutine, or a pool of clients). No hidden retries:
// a failed write may or may not have applied.
//
// Hot path: commands are appended into a reused write buffer and sent
// in one Write; replies are parsed in place from a buffered reader
// (ReadSlice, no per-reply allocation except a GET value / error
// message). The per-operation deadline is refreshed at most twice per
// timeout window instead of a SetDeadline syscall per operation; the
// effective deadline is therefore between timeout/2 and timeout from
// the start of an operation.
package beat

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"time"
)

// Typed errors. Server -ERR replies come back as *ServerError.
var (
	ErrInvalidToken = errors.New("beat: token must be printable ASCII 0x21..0x7e, 1..256 bytes, no spaces")
	ErrClosed       = errors.New("beat: client closed")
	ErrProtocol     = errors.New("beat: reply did not match the protocol spec")
)

// ServerError is a -ERR reply from the server; Message is preserved.
type ServerError struct{ Message string }

func (e *ServerError) Error() string { return "beat: server error: " + e.Message }

type Client struct {
	conn       net.Conn
	r          *bufio.Reader
	wbuf       []byte
	lineBuf    []byte // only for replies longer than the read buffer
	timeout    time.Duration
	deadlineAt time.Time
	closed     bool
}

// Connect dials host:port. timeout applies to dial and to each
// operation as a deadline (0 = no timeout).
func Connect(addr string, timeout time.Duration) (*Client, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	return &Client{
		conn: conn,
		// Small read buffer: replies are short (values <=256 bytes).
		// Longer lines (only -ERR can approach the 8192 cap) are
		// accumulated by readLine into a reused buffer.
		r:       bufio.NewReaderSize(conn, 2048),
		wbuf:    make([]byte, 0, 512),
		timeout: timeout,
	}, nil
}

// Close sends QUIT best-effort and closes the connection.
func (c *Client) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	c.refreshDeadline()
	_, _ = c.conn.Write([]byte("QUIT\n"))
	_, _ = c.r.ReadSlice('\n')
	return c.conn.Close()
}

func (c *Client) refreshDeadline() {
	if c.timeout <= 0 {
		return
	}
	now := time.Now()
	if now.Sub(c.deadlineAt) < c.timeout/2 {
		return
	}
	c.deadlineAt = now
	_ = c.conn.SetDeadline(now.Add(c.timeout))
}

func validToken(t string) bool {
	if len(t) == 0 || len(t) > 256 {
		return false
	}
	for i := 0; i < len(t); i++ {
		if t[i] < 0x21 || t[i] > 0x7e {
			return false
		}
	}
	return true
}

type cmdKind byte

const (
	kindPing cmdKind = iota
	kindGet
	kindSet
	kindDel
	kindIncr
	kindAddSet
	kindHasSet
)

// Cmd is one pipelined command. Build with Ping/Get/Set/Del/Incr/AddSet/HasSet.
type Cmd struct {
	kind  cmdKind
	key   string
	value string
}

func Ping() Cmd                     { return Cmd{kind: kindPing} }
func Get(key string) Cmd            { return Cmd{kind: kindGet, key: key} }
func Set(key, value string) Cmd     { return Cmd{kind: kindSet, key: key, value: value} }
func Del(key string) Cmd            { return Cmd{kind: kindDel, key: key} }
func Incr(key string) Cmd           { return Cmd{kind: kindIncr, key: key} }
func AddSet(key, member string) Cmd { return Cmd{kind: kindAddSet, key: key, value: member} }
func HasSet(key, member string) Cmd { return Cmd{kind: kindHasSet, key: key, value: member} }

func appendCmd(buf []byte, cmd Cmd) ([]byte, error) {
	switch cmd.kind {
	case kindPing:
		return append(buf, "PING\n"...), nil
	case kindGet, kindDel, kindIncr:
		if !validToken(cmd.key) {
			return buf, ErrInvalidToken
		}
		switch cmd.kind {
		case kindGet:
			buf = append(buf, "GET "...)
		case kindDel:
			buf = append(buf, "DEL "...)
		case kindIncr:
			buf = append(buf, "INCR "...)
		}
		buf = append(buf, cmd.key...)
		return append(buf, '\n'), nil
	default:
		if !validToken(cmd.key) || !validToken(cmd.value) {
			return buf, ErrInvalidToken
		}
		switch cmd.kind {
		case kindSet:
			buf = append(buf, "SET "...)
		case kindAddSet:
			buf = append(buf, "ADDSET "...)
		case kindHasSet:
			buf = append(buf, "HASSET "...)
		}
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.value...)
		return append(buf, '\n'), nil
	}
}

// Result is one command's outcome in a pipeline.
type Result struct {
	Err   error
	Found bool
	Value string
	Total int64
}

func parseReply(kind cmdKind, line []byte) Result {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	if len(line) >= 4 && string(line[:4]) == "-ERR" {
		msg := line[4:]
		if len(msg) > 0 && msg[0] == ' ' {
			msg = msg[1:]
		}
		return Result{Err: &ServerError{Message: string(msg)}}
	}
	switch kind {
	case kindPing:
		if string(line) == "+PONG" {
			return Result{}
		}
	case kindSet, kindAddSet:
		if string(line) == "+OK" {
			return Result{}
		}
	case kindGet:
		if string(line) == "$-1" {
			return Result{Found: false}
		}
		if len(line) > 0 && line[0] == '$' && len(line)-1 <= 256 {
			return Result{Found: true, Value: string(line[1:])}
		}
	case kindDel, kindHasSet:
		if string(line) == ":1" {
			return Result{Found: true}
		}
		if string(line) == ":0" {
			return Result{Found: false}
		}
	case kindIncr:
		if len(line) > 1 && line[0] == ':' {
			if n, ok := parseInt(line[1:]); ok {
				return Result{Total: n}
			}
		}
	}
	return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, string(line))}
}

func parseInt(b []byte) (int64, bool) {
	var n int64
	neg := false
	i := 0
	if len(b) > 0 && (b[0] == '-' || b[0] == '+') {
		neg = b[0] == '-'
		i++
	}
	if i == len(b) {
		return 0, false
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return 0, false
		}
		n = n*10 + int64(b[i]-'0')
	}
	if neg {
		n = -n
	}
	return n, true
}

// readLine returns one reply line without the trailing '\n'. The
// slice aliases internal buffers: valid only until the next read.
func (c *Client) readLine() ([]byte, error) {
	line, err := c.r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		c.lineBuf = append(c.lineBuf[:0], line...)
		for err == bufio.ErrBufferFull {
			line, err = c.r.ReadSlice('\n')
			c.lineBuf = append(c.lineBuf, line...)
		}
		if err != nil {
			return nil, err
		}
		return c.lineBuf[:len(c.lineBuf)-1], nil
	}
	if err != nil {
		return nil, err
	}
	return line[:len(line)-1], nil
}

// Pipeline sends all commands in one write and reads replies in order
// (server guarantees per-connection FIFO). Invalid token anywhere =>
// nothing is sent. On IO failure it returns results received so far
// plus the error; the connection is then unusable.
func (c *Client) Pipeline(cmds []Cmd) ([]Result, error) {
	return c.PipelineInto(cmds, make([]Result, len(cmds)))
}

// PipelineInto is Pipeline with caller-owned results storage: pass a
// reused slice (len >= len(cmds), or nil) to avoid allocating per
// batch. Returns the filled prefix of results.
func (c *Client) PipelineInto(cmds []Cmd, results []Result) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	buf := c.wbuf[:0]
	var err error
	for _, cmd := range cmds {
		buf, err = appendCmd(buf, cmd)
		if err != nil {
			c.wbuf = buf
			return nil, err
		}
	}
	c.wbuf = buf
	c.refreshDeadline()
	if _, err := c.conn.Write(buf); err != nil {
		c.closed = true
		return nil, err
	}
	if cap(results) < len(cmds) {
		results = make([]Result, len(cmds))
	} else {
		results = results[:len(cmds)]
	}
	for i, cmd := range cmds {
		line, err := c.readLine()
		if err != nil {
			c.closed = true
			return results[:i], err
		}
		results[i] = parseReply(cmd.kind, line)
	}
	return results, nil
}

func (c *Client) one(cmd Cmd) (Result, error) {
	if c.closed {
		return Result{}, ErrClosed
	}
	buf, err := appendCmd(c.wbuf[:0], cmd)
	c.wbuf = buf
	if err != nil {
		return Result{}, err
	}
	c.refreshDeadline()
	if _, err := c.conn.Write(buf); err != nil {
		c.closed = true
		return Result{}, err
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return Result{}, err
	}
	res := parseReply(cmd.kind, line)
	return res, res.Err
}

func (c *Client) Ping() error {
	_, err := c.one(Ping())
	return err
}

// Get returns the value and whether the key exists. Counters read as decimal.
func (c *Client) Get(key string) (string, bool, error) {
	r, err := c.one(Get(key))
	return r.Value, r.Found, err
}

// GetBytes is Get without the string copy: the value is appended to
// buf (pass buf[:0] with spare capacity to reuse it) and the extended
// slice returned. On a miss buf is returned unchanged, found=false.
func (c *Client) GetBytes(key string, buf []byte) ([]byte, bool, error) {
	if c.closed {
		return buf, false, ErrClosed
	}
	wbuf, err := appendCmd(c.wbuf[:0], Get(key))
	c.wbuf = wbuf
	if err != nil {
		return buf, false, err
	}
	c.refreshDeadline()
	if _, err := c.conn.Write(wbuf); err != nil {
		c.closed = true
		return buf, false, err
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return buf, false, err
	}
	if len(line) >= 4 && string(line[:4]) == "-ERR" {
		return buf, false, parseReply(kindGet, line).Err
	}
	if string(line) == "$-1" {
		return buf, false, nil
	}
	if len(line) > 0 && line[0] == '$' && len(line)-1 <= 256 {
		return append(buf, line[1:]...), true, nil
	}
	return buf, false, parseReply(kindGet, line).Err
}

func (c *Client) Set(key, value string) error {
	_, err := c.one(Set(key, value))
	return err
}

// Del reports whether the key existed.
func (c *Client) Del(key string) (bool, error) {
	r, err := c.one(Del(key))
	return r.Found, err
}

// Incr increments the G-Counter and returns the new total.
func (c *Client) Incr(key string) (int64, error) {
	r, err := c.one(Incr(key))
	return r.Total, err
}

func (c *Client) AddSet(key, member string) error {
	_, err := c.one(AddSet(key, member))
	return err
}

func (c *Client) HasSet(key, member string) (bool, error) {
	r, err := c.one(HasSet(key, member))
	return r.Found, err
}
