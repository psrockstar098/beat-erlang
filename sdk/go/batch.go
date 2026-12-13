package beat

// Batch is a reusable pipeline builder: append commands, send them
// in one write with PipelineBatch, Reset, reuse. It is the Go twin
// of building a beat_cmd array in C (beat_cmd_set(...) etc.).
//
//	b := beat.NewBatch()
//	b.Set("k", "v").Incr("visits").Get("k")
//	results, err := c.PipelineBatch(b, results[:0])
//
// A Batch is not safe for concurrent use; keep one per goroutine
// (like the Client). Reusing the same Batch shape repeatedly also
// hits the client's prepared-pipeline cache.
type Batch struct {
	cmds []Cmd
}

// NewBatch returns an empty Batch. capacity hints the command count
// to avoid growth allocations (0 = default).
func NewBatch(capacity int) *Batch {
	if capacity < 0 {
		capacity = 0
	}
	return &Batch{cmds: make([]Cmd, 0, capacity)}
}

func (b *Batch) Ping() *Batch { b.cmds = append(b.cmds, Ping()); return b }
func (b *Batch) Get(key string) *Batch {
	b.cmds = append(b.cmds, Get(key))
	return b
}
func (b *Batch) Set(key, value string) *Batch {
	b.cmds = append(b.cmds, Set(key, value))
	return b
}
func (b *Batch) Del(key string) *Batch {
	b.cmds = append(b.cmds, Del(key))
	return b
}
func (b *Batch) Incr(key string) *Batch {
	b.cmds = append(b.cmds, Incr(key))
	return b
}
func (b *Batch) AddSet(key, member string) *Batch {
	b.cmds = append(b.cmds, AddSet(key, member))
	return b
}
func (b *Batch) HasSet(key, member string) *Batch {
	b.cmds = append(b.cmds, HasSet(key, member))
	return b
}

// Len returns the number of queued commands.
func (b *Batch) Card(key string) *Batch {
	b.cmds = append(b.cmds, Card(key))
	return b
}
func (b *Batch) Members(key string) *Batch {
	b.cmds = append(b.cmds, Members(key))
	return b
}
func (b *Batch) Publish(channel, message string) *Batch {
	b.cmds = append(b.cmds, Publish(channel, message))
	return b
}
func (b *Batch) HDel(key, field string) *Batch {
	b.cmds = append(b.cmds, HDel(key, field))
	return b
}
func (b *Batch) HGetAll(key string) *Batch {
	b.cmds = append(b.cmds, HGetAll(key))
	return b
}
func (b *Batch) HLen(key string) *Batch {
	b.cmds = append(b.cmds, HLen(key))
	return b
}
func (b *Batch) HIncrBy(key, field string, delta int64) *Batch {
	b.cmds = append(b.cmds, HIncrBy(key, field, delta))
	return b
}
func (b *Batch) Channels(pattern string) *Batch {
	b.cmds = append(b.cmds, Channels(pattern))
	return b
}

func (b *Batch) Len() int { return len(b.cmds) }

// Reset empties the batch, keeping its capacity for reuse.
func (b *Batch) Reset() *Batch { b.cmds = b.cmds[:0]; return b }

// Cmds exposes the queued commands (e.g. for PipelineIntoContext).
// The slice is owned by the Batch; do not retain it past Reset.
func (b *Batch) Cmds() []Cmd { return b.cmds }

// PipelineBatch sends the batch in one write and fills results
// (caller-owned, like PipelineInto). The batch is not cleared;
// call Reset to reuse it.
func (c *Client) PipelineBatch(b *Batch, results []Result) ([]Result, error) {
	return c.PipelineInto(b.cmds, results)
}

func (b *Batch) IncrBy(key string, d int64) *Batch {
	b.cmds = append(b.cmds, IncrBy(key, d))
	return b
}
func (b *Batch) DelSet(key, member string) *Batch {
	b.cmds = append(b.cmds, DelSet(key, member))
	return b
}
func (b *Batch) HSet(key, field, value string) *Batch {
	b.cmds = append(b.cmds, HSet(key, field, value))
	return b
}
func (b *Batch) HGet(key, field string) *Batch {
	b.cmds = append(b.cmds, HGet(key, field))
	return b
}

// Add appends any Cmd (e.g. with WithOptions/Quiet).
func (b *Batch) Add(cmd Cmd) *Batch { b.cmds = append(b.cmds, cmd); return b }

// Envelope sends the batch as one BATCH frame (v2; Pipeline on v1).
// Not a transaction: per-slot results report partial failure.
func (c *Client) Envelope(b *Batch, results []Result) ([]Result, error) {
	if c.wire != wireV221 {
		return c.PipelineInto(b.cmds, results)
	}
	return c.execV2Into(b.cmds, results, true)
}
