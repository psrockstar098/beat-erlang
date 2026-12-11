// Package beat is the Go client SDK for the beat-erlang protocol.
// Design: docs/sdk.md in the repo root. Pure Go, no cgo.
//
// One connection per Client; a Client is not safe for concurrent use
// (use one per goroutine, or a pool of clients). No hidden retries:
// a failed write may or may not have applied.
package beat

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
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
	conn    net.Conn
	r       *bufio.Reader
	timeout time.Duration
	closed  bool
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
	return &Client{conn: conn, r: bufio.NewReaderSize(conn, 8192), timeout: timeout}, nil
}

// Close sends QUIT best-effort and closes the connection.
func (c *Client) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	c.setDeadline()
	_, _ = c.conn.Write([]byte("QUIT\n"))
	_, _ = c.r.ReadString('\n') // +OK, best effort
	return c.conn.Close()
}

func (c *Client) setDeadline() {
	if c.timeout > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	}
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

// Cmd is one pipelined command. Build with Ping/Get/Set/Del/Incr/AddSet/HasSet.
type Cmd struct {
	kind  string
	key   string
	value string
}

func Ping() Cmd                     { return Cmd{kind: "PING"} }
func Get(key string) Cmd            { return Cmd{kind: "GET", key: key} }
func Set(key, value string) Cmd     { return Cmd{kind: "SET", key: key, value: value} }
func Del(key string) Cmd            { return Cmd{kind: "DEL", key: key} }
func Incr(key string) Cmd           { return Cmd{kind: "INCR", key: key} }
func AddSet(key, member string) Cmd { return Cmd{kind: "ADDSET", key: key, value: member} }
func HasSet(key, member string) Cmd { return Cmd{kind: "HASSET", key: key, value: member} }

func (cmd Cmd) line() (string, error) {
	switch cmd.kind {
	case "PING":
		return "PING\n", nil
	case "GET", "DEL", "INCR":
		if !validToken(cmd.key) {
			return "", ErrInvalidToken
		}
		return cmd.kind + " " + cmd.key + "\n", nil
	default: // SET, ADDSET, HASSET
		if !validToken(cmd.key) || !validToken(cmd.value) {
			return "", ErrInvalidToken
		}
		return cmd.kind + " " + cmd.key + " " + cmd.value + "\n", nil
	}
}

// Result is one command's outcome in a pipeline.
type Result struct {
	Err   error  // nil, *ServerError, or ErrProtocol
	Found bool   // GET/DEL/HASSET
	Value string // GET value when Found
	Total int64  // INCR total
}

func parseReply(kind, line string) Result {
	if strings.HasPrefix(line, "-ERR") {
		msg := strings.TrimPrefix(line, "-ERR ")
		return Result{Err: &ServerError{Message: msg}}
	}
	switch kind {
	case "PING":
		if line == "+PONG" {
			return Result{}
		}
	case "SET", "ADDSET":
		if line == "+OK" {
			return Result{}
		}
	case "GET":
		if line == "$-1" {
			return Result{Found: false}
		}
		if strings.HasPrefix(line, "$") && len(line)-1 <= 256 {
			return Result{Found: true, Value: line[1:]}
		}
	case "DEL", "HASSET":
		if line == ":1" {
			return Result{Found: true}
		}
		if line == ":0" {
			return Result{Found: false}
		}
	case "INCR":
		if strings.HasPrefix(line, ":") {
			if n, err := strconv.ParseInt(line[1:], 10, 64); err == nil {
				return Result{Total: n}
			}
		}
	}
	return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, line)}
}

// Pipeline sends all commands in one write and reads replies in order
// (server guarantees per-connection FIFO). Invalid token anywhere =>
// nothing is sent. On IO failure it returns results received so far
// plus the error; the connection is then unusable.
func (c *Client) Pipeline(cmds []Cmd) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	var sb strings.Builder
	for _, cmd := range cmds {
		line, err := cmd.line()
		if err != nil {
			return nil, err
		}
		sb.WriteString(line)
	}
	c.setDeadline()
	if _, err := c.conn.Write([]byte(sb.String())); err != nil {
		c.closed = true
		return nil, err
	}
	results := make([]Result, 0, len(cmds))
	for _, cmd := range cmds {
		line, err := c.r.ReadString('\n')
		if err != nil {
			c.closed = true
			return results, err
		}
		results = append(results, parseReply(cmd.kind, strings.TrimRight(line, "\r\n")))
	}
	return results, nil
}

func (c *Client) one(cmd Cmd) (Result, error) {
	res, err := c.Pipeline([]Cmd{cmd})
	if err != nil {
		return Result{}, err
	}
	return res[0], res[0].Err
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
