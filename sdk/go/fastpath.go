package beat

import (
	"runtime"
	"sync/atomic"
)

// Fast-path budget: the Linux blocking-fd transport wins for a
// bounded number of concurrent clients (no netpoller park/wakeup
// per op), but a goroutine blocked on a reply holds an OS thread,
// so thousands of in-flight clients thrash the scheduler and lose
// to the netpoller (measured 2026-12-12 ramp: SDK ~half of raw
// throughput at 500-3000 conns, p99 3-4x worse). The fix is an
// auto-switch, not a mode the caller must remember: the first
// FastPathBudget live clients in the process take the blocking-fd
// path; clients beyond the budget transparently use net.Conn +
// netpoller (same buffers, parser, and API — only the wait
// mechanism differs). Single-client and pipeline workloads keep
// the fast path; many-client workloads get netpoller scaling.
//
// The budget counts live clients, not in-flight operations: a
// client holds its slot from Connect until its transport closes
// (Close, or Reconnect replacing it). Mostly-idle clients therefore
// hold slots that busier later clients could use — the later
// clients still work at netpoller speed, and callers who know
// their shape can pin it: Options.NoFastPath for idle fleets,
// Options.ForceFastPath for a known-small hot set, or
// SetFastPathBudget to size the budget to the machine.

var (
	fastPathBudget atomic.Int64
	fastPathLive   atomic.Int64
)

func init() {
	fastPathBudget.Store(int64(defaultFastPathBudget()))
}

// defaultFastPathBudget scales with available parallelism: blocked
// threads only help while the machine can run the woken goroutines.
// Measured on the 4-CPU dev VM under load (2026-12-13): budget 32
// still cost ~20-30% many-connection throughput vs raw, budget 8
// was within noise of budget 0 at 100-500 conns and far ahead of
// unbounded. 2 per core, clamped to [4, 32].
func defaultFastPathBudget() int {
	n := 2 * runtime.GOMAXPROCS(0)
	if n < 4 {
		n = 4
	}
	if n > 32 {
		n = 32
	}
	return n
}

// SetFastPathBudget sets how many live clients may use the Linux
// blocking-fd fast path at once; further Connect calls use the
// netpoller path. n == 0 disables the fast path for new clients,
// n < 0 makes it unlimited (the pre-budget behavior — expect
// thread-per-in-flight-reply scaling). Affects new connections
// only; existing clients keep their transport. Safe to call
// concurrently with Connect.
func SetFastPathBudget(n int) {
	fastPathBudget.Store(int64(n))
}

// FastPathBudget returns the current budget (see SetFastPathBudget).
func FastPathBudget() int {
	return int(fastPathBudget.Load())
}

// FastPathLive returns how many live clients currently hold a
// fast-path slot (for metrics; includes ForceFastPath clients).
func FastPathLive() int {
	return int(fastPathLive.Load())
}

// acquireFastSlot claims a budget slot if one is free.
func acquireFastSlot(force bool) bool {
	for {
		live := fastPathLive.Load()
		if !force {
			budget := fastPathBudget.Load()
			if budget == 0 || (budget > 0 && live >= budget) {
				return false
			}
		}
		if fastPathLive.CompareAndSwap(live, live+1) {
			return true
		}
	}
}

func releaseFastSlot() {
	fastPathLive.Add(-1)
}
