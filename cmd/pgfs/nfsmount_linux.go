package main

import (
	"fmt"
	"os/exec"
)

const defaultBackend = "fuse"

// nfsMountCommand mounts the local pgfs NFS server with the kernel NFS
// client (needs root and nfs-common / nfs-utils).
func nfsMountCommand(port int, dir string, readOnly bool) *exec.Cmd {
	opts := fmt.Sprintf("vers=3,proto=tcp,port=%d,mountport=%d,nolock,noacl,soft,timeo=50,retrans=4,"+
		"rsize=1048576,wsize=1048576,actimeo=1", port, port)
	if readOnly {
		opts += ",ro"
	}
	return exec.Command("mount", "-t", "nfs", "-o", opts, "127.0.0.1:/", dir)
}

func unmountCommands(dir string) []*exec.Cmd {
	return []*exec.Cmd{exec.Command("umount", dir), exec.Command("umount", "-l", dir)}
}
