//go:build !linux

package beat

import (
	"errors"
	"net"
	"time"
)

// No blocking-fd fast path off Linux; net.Conn path only.
func fastFd(conn net.Conn, timeout time.Duration, busyPollMicros int) (int, bool) {
	return -1, false
}

func writeFd(fd int, b []byte) error { return errors.New("beat: fast path unavailable") }
func readFd(fd int, b []byte) (int, error) {
	return 0, errors.New("beat: fast path unavailable")
}
func closeFd(fd int) error { return errors.New("beat: fast path unavailable") }

func shutdownFd(fd int) {}

func setFdTimeout(fd int, d time.Duration) {}
