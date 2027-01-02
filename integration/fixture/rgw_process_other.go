//go:build !linux

package main

import "os/exec"

// Native RGW checkpoints require Linux.
func rgwProcessGroup(*exec.Cmd) func() { return func() {} }
