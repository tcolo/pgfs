//go:build !darwin && !linux

package main

import "os/exec"

const defaultBackend = "nfs"

func nfsMountCommand(port int, dir string, readOnly bool) *exec.Cmd { return nil }

func unmountCommands(dir string) []*exec.Cmd { return nil }
