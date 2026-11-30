//go:build windows

package cloudsigma

import "os/exec"

// ponytail: Windows kills only sh itself on cancel; cmd.WaitDelay still bounds
// the wait on pipes a descendant holds. Use a job object if that matters.
func killProcessGroupOnCancel(cmd *exec.Cmd) {}
