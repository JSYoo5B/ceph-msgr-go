package main

import (
	"os/exec"
	"syscall"
	"time"
)

// The test binary owns the cluster. Interrupt it together with the go tool,
// then give its independent cleanup contexts time to finish. StdoutPipe may
// stay open in the child even after go exits, so arm escalation before Wait.
func rgwProcessGroup(cmd *exec.Cmd) func() {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 2 * time.Minute
	var kill *time.Timer
	killed := make(chan struct{})
	cmd.Cancel = func() error {
		pid := -cmd.Process.Pid
		if err := syscall.Kill(pid, syscall.SIGINT); err != nil {
			return err
		}
		kill = time.AfterFunc(cmd.WaitDelay, func() { _ = syscall.Kill(pid, syscall.SIGKILL); close(killed) })
		return nil
	}
	return func() {
		// Wait joins Cancel. A child can close stdout before its cleanup ends.
		if kill == nil {
			return
		}
		defer kill.Stop()
		for syscall.Kill(-cmd.Process.Pid, 0) == nil {
			select {
			case <-killed:
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}
