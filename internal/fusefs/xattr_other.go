//go:build !linux

package fusefs

import "syscall"

// errNoXattr is what getxattr returns for a missing attribute.
const errNoXattr = syscall.ENOATTR
