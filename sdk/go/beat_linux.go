//go:build linux

package beat

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"
)

// soBusyPoll is SO_BUSY_POLL (not in stdlib syscall on all arches).
const soBusyPoll = 46

// fastFd dups the socket, switches it to blocking mode, and applies
// busy-poll + read/write timeouts. On success the caller closes the
// original net.Conn (dup shares file status flags) and uses fd only.
// On any failure it restores non-blocking mode and returns ok=false,
// leaving conn usable on the netpoller path.
func fastFd(conn net.Conn, timeout time.Duration, busyPollMicros int) (int, bool) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return -1, false
	}
	f, err := tcp.File()
	if err != nil {
		return -1, false
	}
	fd := int(f.Fd())
	restore := func() (int, bool) {
		_ = syscall.SetNonblock(fd, true)
		_ = f.Close()
		return -1, false
	}
	if err := syscall.SetNonblock(fd, false); err != nil {
		return restore()
	}
	if busyPollMicros > 0 {
		// Best-effort: kernel may not support it (old kernel,
		// sysctl net.core.busy_poll=0 caps it). Not fatal.
		_ = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, soBusyPoll, busyPollMicros)
	}
	if timeout > 0 {
		tv := syscall.NsecToTimeval(timeout.Nanoseconds())
		if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv); err != nil {
			return restore()
		}
		if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv); err != nil {
			return restore()
		}
	}
	// Keep f alive conceptually: fd is ours now; closing f would
	// close the dup. Leak the os.File wrapper deliberately (one
	// per client, released when fd closes at Client.Close; the
	// finalizer may also run after that — closing an already
	// closed fd number is the risk, so disable it).
	// (os.File has no exported finalizer control; instead we dup
	// again via F_DUPFD_CLOEXEC and close f.)
	fd2, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd),
		uintptr(syscall.F_DUPFD_CLOEXEC), 0)
	_ = f.Close()
	if errno != 0 {
		// fd was closed by f.Close(); socket survives only via the
		// original conn, but flags are now blocking. Restore
		// non-blocking through the conn's fd via RawConn.
		if rc, err := tcp.SyscallConn(); err == nil {
			_ = rc.Control(func(cfd uintptr) {
				_ = syscall.SetNonblock(int(cfd), true)
			})
		}
		return -1, false
	}
	return int(fd2), true
}

func writeFd(fd int, b []byte) error {
	for len(b) > 0 {
		n, err := syscall.Write(fd, b)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.EAGAIN) {
				return fmt.Errorf("%w: write timeout", os.ErrDeadlineExceeded)
			}
			return err
		}
		b = b[n:]
	}
	return nil
}

func readFd(fd int, b []byte) (int, error) {
	for {
		n, err := syscall.Read(fd, b)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.EAGAIN) {
				return 0, fmt.Errorf("%w: read timeout", os.ErrDeadlineExceeded)
			}
			return 0, err
		}
		return n, nil
	}
}

func closeFd(fd int) error {
	return syscall.Close(fd)
}

// shutdownFd wakes a goroutine blocked in read/write on fd
// (context cancellation). The fd stays open for Close to release.
func shutdownFd(fd int) {
	_ = syscall.Shutdown(fd, syscall.SHUT_RDWR)
}

// setFdTimeout sets SO_RCVTIMEO/SO_SNDTIMEO (0 clears).
func setFdTimeout(fd int, d time.Duration) {
	var tv syscall.Timeval
	if d > 0 {
		tv = syscall.NsecToTimeval(d.Nanoseconds())
	}
	_ = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
	_ = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &tv)
}
