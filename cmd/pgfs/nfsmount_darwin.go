package main

import (
	"fmt"
	"os/exec"
)

const defaultBackend = "nfs"

// nfsMountCommand mounts the local pgfs NFS server with macOS's own client,
// so no kernel extension (macFUSE) is needed.
func nfsMountCommand(port int, dir string, readOnly bool) *exec.Cmd {
	opts := fmt.Sprintf("vers=3,tcp,port=%d,mountport=%d,locallocks,noresvport,soft,intr,timeo=50,retrans=4,"+
		"rsize=1048576,wsize=1048576,actimeo=1,nonegnamecache,nfc", port, port)
	if readOnly {
		opts += ",rdonly"
	}
	return exec.Command("/sbin/mount_nfs", "-o", opts, "127.0.0.1:/", dir)
}

func unmountCommands(dir string) []*exec.Cmd {
	return []*exec.Cmd{
		exec.Command("/sbin/umount", dir),
		exec.Command("/usr/sbin/diskutil", "unmount", "force", dir),
	}
}
