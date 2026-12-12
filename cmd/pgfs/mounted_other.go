//go:build !unix

package main

func isMountPoint(dir string) bool { return true }
