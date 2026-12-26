//go:build unix

package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestSecondSignalEndsTheProcess(t *testing.T) {
	if os.Getenv("TELDRIVE_TEST_SIGNAL_CHILD") == "1" {
		ctx, stop := signalContext()
		defer stop()
		fmt.Print("1")
		<-ctx.Done()
		fmt.Print("2")
		time.Sleep(20 * time.Second) // a shutdown that hangs
		return
	}
	child := exec.Command(os.Args[0], "-test.run=^TestSecondSignalEndsTheProcess$")
	child.Env = append(os.Environ(), "TELDRIVE_TEST_SIGNAL_CHILD=1")
	output, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer child.Process.Kill()
	for range 2 { // the child is ready, then the child has seen the first signal
		if _, err := io.ReadFull(output, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if err := child.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
	}
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	for deadline := time.After(5 * time.Second); ; {
		select {
		case <-exited:
			if status := child.ProcessState.Sys().(syscall.WaitStatus); !status.Signaled() || status.Signal() != syscall.SIGTERM {
				t.Fatalf("child ended with %v, want SIGTERM", child.ProcessState)
			}
			return
		case <-time.After(20 * time.Millisecond):
			_ = child.Process.Signal(syscall.SIGTERM) // the default handling returns just after the first signal
		case <-deadline:
			t.Fatal("child still running after the second signal")
		}
	}
}
