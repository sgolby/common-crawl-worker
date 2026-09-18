//go:build !linux

// cpucheck_notlinux.go — stubs for non-linux builds (cpucheck_linux.go is linux-only).
package main

import "context"

func (c *worker) runCPUCheck(_ context.Context) {}
