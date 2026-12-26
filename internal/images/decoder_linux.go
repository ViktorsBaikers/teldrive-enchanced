package images

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// ownProgram is the file that runs, also after an update has put another one in its place.
func ownProgram() string {
	// Go closes its own files in a new program, but not those that the server was given at its start.
	_ = unix.CloseRange(3, ^uint(0), unix.CLOSE_RANGE_CLOEXEC)
	return "/proc/self/exe"
}

func decoderAttributes() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

// limitMemory counts writable memory. RLIMIT_AS would also count the more than 1 GiB of addresses
// that each Go program reserves and never uses.
func limitMemory() {
	var limit syscall.Rlimit
	err := syscall.Getrlimit(syscall.RLIMIT_DATA, &limit)
	if err == nil {
		limit.Max = min(limit.Max, decoderMemory)
		limit.Cur = limit.Max
		err = syscall.Setrlimit(syscall.RLIMIT_DATA, &limit)
	}
	if err != nil {
		panic(err)
	}
	// A machine without memory ends the decoder, not the server.
	_ = os.WriteFile("/proc/self/oom_score_adj", []byte("1000"), 0)
}
