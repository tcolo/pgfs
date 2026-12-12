// Package fusefs adapts a vfs.FS to FUSE using go-fuse's node API.
//
// Every node only knows its place in the kernel's tree; all state lives in
// PostgreSQL and is fetched by path on demand. Open files are buffered in
// memory and committed in a single transaction on flush/fsync/close, so
// readers always see either the old or the new content, never a mix.
package fusefs

import (
	"context"
	"log"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/tcolo/pgfs/internal/vfs"
)

// Config controls the mount.
type Config struct {
	CacheTimeout time.Duration // kernel entry/attr cache; 0 = always ask PostgreSQL
	AllowOther   bool
	Debug        bool
	ReadOnly     bool
	PageCache    bool // let plain readers use the kernel page cache
	FsName       string
	Logger       *log.Logger
}

// Root is the root node; it also holds shared state.
type Root struct {
	node
	FS  *vfs.FS
	cfg Config
	log *log.Logger

	mu   sync.Mutex
	open map[uint64]map[*handle]struct{} // ino -> open handles (for size while writing)
}

type node struct {
	fs.Inode
	root *Root
}

var (
	_ fs.NodeGetattrer  = (*node)(nil)
	_ fs.NodeSetattrer  = (*node)(nil)
	_ fs.NodeLookuper   = (*node)(nil)
	_ fs.NodeReaddirer  = (*node)(nil)
	_ fs.NodeMkdirer    = (*node)(nil)
	_ fs.NodeCreater    = (*node)(nil)
	_ fs.NodeUnlinker   = (*node)(nil)
	_ fs.NodeRmdirer    = (*node)(nil)
	_ fs.NodeRenamer    = (*node)(nil)
	_ fs.NodeSymlinker  = (*node)(nil)
	_ fs.NodeReadlinker = (*node)(nil)
	_ fs.NodeOpener     = (*node)(nil)
	_ fs.NodeStatfser   = (*node)(nil)
)

// Mount mounts f at dir and returns the running server.
func Mount(dir string, f *vfs.FS, cfg Config) (*fuse.Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.FsName == "" {
		cfg.FsName = "pgfs"
	}
	r := &Root{FS: f, cfg: cfg, log: cfg.Logger, open: map[uint64]map[*handle]struct{}{}}
	r.root = r
	timeout := cfg.CacheTimeout
	neg := time.Duration(0)
	opts := &fs.Options{
		EntryTimeout:    &timeout,
		AttrTimeout:     &timeout,
		NegativeTimeout: &neg,
		RootStableAttr:  &fs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR},
		MountOptions: fuse.MountOptions{
			FsName:     cfg.FsName,
			Name:       "pgfs",
			AllowOther: cfg.AllowOther,
			Debug:      cfg.Debug,
			MaxWrite:   1 << 20,
		},
	}
	if cfg.ReadOnly {
		opts.MountOptions.Options = append(opts.MountOptions.Options, "ro")
	}
	return fs.Mount(dir, r, opts)
}

func (n *node) path() string { return "/" + n.Path(nil) }

func (n *node) childPath(name string) string {
	p := n.path()
	if p == "/" {
		return "/" + name
	}
	return p + "/" + name
}

func cred(ctx context.Context) vfs.Cred {
	if c, ok := fuse.FromContext(ctx); ok {
		return vfs.Cred{UID: c.Uid, GID: c.Gid}
	}
	return vfs.Cred{UID: uint32(syscall.Getuid()), GID: uint32(syscall.Getgid())}
}

func typeBits(k vfs.Kind) uint32 {
	switch k {
	case vfs.Dir:
		return syscall.S_IFDIR
	case vfs.Symlink:
		return syscall.S_IFLNK
	}
	return syscall.S_IFREG
}

func (r *Root) errno(op, p string, err error) syscall.Errno {
	e := vfs.Errno(err)
	if e == syscall.EIO {
		r.log.Printf("pgfs: %s %s: %v", op, p, err)
	}
	return e
}

func (r *Root) fill(a vfs.Attr, out *fuse.Attr) {
	out.Ino = a.Ino
	out.Mode = typeBits(a.Kind) | (a.Mode & 0o7777)
	out.Size = a.Size
	out.Blocks = (a.Size + 511) / 512
	out.Blksize = 4096
	out.Nlink = 1
	if a.Kind == vfs.Dir {
		out.Nlink = 2
	}
	out.Uid, out.Gid = a.UID, a.GID
	if a.UID == 0 && a.GID == 0 && (r.FS.IsVirtualIno(a.Ino) || a.Ino == 1) { // virtual entries and the root row
		out.Uid, out.Gid = uint32(syscall.Getuid()), uint32(syscall.Getgid())
	}
	mt, ct := a.Mtime, a.Ctime
	out.SetTimes(&mt, &mt, &ct)
}

func (r *Root) entryOut(a vfs.Attr, out *fuse.EntryOut) {
	r.fill(a, &out.Attr)
	out.SetEntryTimeout(r.cfg.CacheTimeout)
	out.SetAttrTimeout(r.cfg.CacheTimeout)
}

func (n *node) newChild(ctx context.Context, a vfs.Attr) *fs.Inode {
	return n.NewInode(ctx, &node{root: n.root}, fs.StableAttr{Mode: typeBits(a.Kind), Ino: a.Ino})
}

func (n *node) inoOf() uint64 { return n.StableAttr().Ino }

// freshWriter returns a writable handle on ino that was opened moments ago
// and has not been written to yet: the handle an O_TRUNC truncate belongs to.
func (r *Root) freshWriter(ino uint64) *handle {
	r.mu.Lock()
	defer r.mu.Unlock()
	var best *handle
	for h := range r.open[ino] {
		h.mu.Lock()
		ok := h.writable && !h.touched && !h.virtual && time.Since(h.opened) < 2*time.Second
		h.mu.Unlock()
		if ok && (best == nil || h.opened.After(best.opened)) {
			best = h
		}
	}
	if best != nil {
		best.mu.Lock()
		best.touched = true
		best.mu.Unlock()
	}
	return best
}

// ---------- node operations ----------

func (n *node) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	p := n.path()
	if h, ok := f.(*handle); ok {
		h.mu.Lock()
		a := h.attr
		bufSize := uint64(len(h.buf))
		h.mu.Unlock()
		if fresh, err := n.root.FS.Stat(ctx, p); err == nil {
			a = fresh
		}
		// The kernel keeps one size per inode, shared by every process.
		// Never report less than the committed size while a write is
		// pending, or concurrent readers would see a truncated file.
		if bufSize > a.Size || h.virtual {
			a.Size = bufSize
		}
		n.root.fill(a, &out.Attr)
		out.SetTimeout(n.root.cfg.CacheTimeout)
		return 0
	}
	a, err := n.root.FS.Stat(ctx, p)
	if err != nil {
		return n.root.errno("getattr", p, err)
	}
	// Other processes see only committed state; uncommitted writes are
	// visible through the writer's own handle (fstat) only.
	n.root.fill(a, &out.Attr)
	out.SetTimeout(n.root.cfg.CacheTimeout)
	return 0
}

func (n *node) Setattr(ctx context.Context, f fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	p := n.path()
	var sa vfs.SetAttr
	if m, ok := in.GetMode(); ok {
		m &= 0o7777
		sa.Mode = &m
	}
	if u, ok := in.GetUID(); ok {
		sa.UID = &u
	}
	if g, ok := in.GetGID(); ok {
		sa.GID = &g
	}
	if t, ok := in.GetMTime(); ok {
		sa.Mtime = &t
	}
	if sz, ok := in.GetSize(); ok {
		if h, isH := f.(*handle); isH {
			// Truncate the open buffer; committed on flush.
			h.truncate(int64(sz))
		} else if h := n.root.freshWriter(n.inoOf()); h != nil {
			// open(O_TRUNC): the kernel opens first, then truncates
			// without a handle (go-fuse does not negotiate atomic
			// O_TRUNC). Apply it to the new handle so the truncation
			// becomes part of the same atomic commit.
			h.truncate(int64(sz))
		} else {
			s := int64(sz)
			sa.Size = &s
		}
	}
	if sa.Mode != nil || sa.UID != nil || sa.GID != nil || sa.Mtime != nil || sa.Size != nil {
		if err := n.root.FS.SetAttr(ctx, p, sa); err != nil {
			return n.root.errno("setattr", p, err)
		}
	}
	return n.Getattr(ctx, f, out)
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.childPath(name)
	a, err := n.root.FS.Stat(ctx, p)
	if err != nil {
		return nil, n.root.errno("lookup", p, err)
	}
	n.root.entryOut(a, out)
	return n.newChild(ctx, a), 0
}

func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	p := n.path()
	ents, err := n.root.FS.ReadDir(ctx, p)
	if err != nil {
		return nil, n.root.errno("readdir", p, err)
	}
	list := make([]fuse.DirEntry, 0, len(ents)+2)
	list = append(list, fuse.DirEntry{Name: ".", Mode: syscall.S_IFDIR}, fuse.DirEntry{Name: "..", Mode: syscall.S_IFDIR})
	for _, e := range ents {
		list = append(list, fuse.DirEntry{Name: e.Name, Mode: typeBits(e.Kind), Ino: e.Ino})
	}
	return fs.NewListDirStream(list), 0
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.childPath(name)
	if err := n.root.FS.Mkdir(ctx, p, mode, cred(ctx)); err != nil {
		return nil, n.root.errno("mkdir", p, err)
	}
	a, err := n.root.FS.Stat(ctx, p)
	if err != nil {
		return nil, n.root.errno("mkdir", p, err)
	}
	n.root.entryOut(a, out)
	return n.newChild(ctx, a), 0
}

func (n *node) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	p := n.childPath(name)
	a, err := n.root.FS.CreateFile(ctx, p, mode, cred(ctx))
	if err != nil {
		return nil, nil, 0, n.root.errno("create", p, err)
	}
	n.root.entryOut(a, out)
	child := n.newChild(ctx, a)
	h := n.root.newHandle(child.Operations().(*node), a, nil, true)
	h.virtual = n.root.FS.IsVirtual(p)
	return child, h, fuse.FOPEN_DIRECT_IO, 0
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	p := n.childPath(name)
	return n.root.errno("unlink", p, n.root.FS.Remove(ctx, p))
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	p := n.childPath(name)
	return n.root.errno("rmdir", p, n.root.FS.Rmdir(ctx, p))
}

func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	const renameNoReplace, renameExchange = 1, 2
	if flags&renameExchange != 0 {
		return syscall.EINVAL
	}
	np, ok := newParent.(*node)
	if !ok {
		if r, isRoot := newParent.(*Root); isRoot {
			np = &r.node
		} else {
			return syscall.EXDEV
		}
	}
	oldp, newp := n.childPath(name), np.childPath(newName)
	return n.root.errno("rename", oldp, n.root.FS.Rename(ctx, oldp, newp, flags&renameNoReplace != 0))
}

func (n *node) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.childPath(name)
	a, err := n.root.FS.Symlink(ctx, target, p, cred(ctx))
	if err != nil {
		return nil, n.root.errno("symlink", p, err)
	}
	n.root.entryOut(a, out)
	return n.newChild(ctx, a), 0
}

func (n *node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	p := n.path()
	t, err := n.root.FS.Readlink(ctx, p)
	if err != nil {
		return nil, n.root.errno("readlink", p, err)
	}
	return []byte(t), 0
}

// Extended attributes are not stored. Answer like a filesystem without
// xattr support so tools such as sed, cp -a and rsync carry on.
func (n *node) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	return 0, errNoXattr
}

func (n *node) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) { return 0, 0 }

func (n *node) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	return syscall.ENOTSUP
}

func (n *node) Removexattr(ctx context.Context, attr string) syscall.Errno { return errNoXattr }

func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	// PostgreSQL has no fixed capacity; report something large and stable.
	const blocks = 1 << 32
	out.Bsize = 4096
	out.Frsize = 4096
	out.Blocks = blocks
	out.Bfree = blocks
	out.Bavail = blocks
	out.Files = 1 << 32
	out.Ffree = 1 << 31
	out.NameLen = 255
	return 0
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	p := n.path()
	a, err := n.root.FS.Stat(ctx, p)
	if err != nil {
		return nil, 0, n.root.errno("open", p, err)
	}
	if a.Kind == vfs.Dir {
		return nil, 0, syscall.EISDIR
	}
	writable := flags&(syscall.O_WRONLY|syscall.O_RDWR) != 0
	virtual := n.root.FS.IsVirtual(p)
	var buf []byte
	// Writes to virtual files replace the whole object (a row, an import,
	// an undo command), so a write-only open starts from an empty buffer.
	// The kernel may have split O_TRUNC off into a separate setattr call.
	writeOnly := flags&syscall.O_ACCMODE == syscall.O_WRONLY
	if (flags&syscall.O_TRUNC == 0 || !writable) && !(virtual && writeOnly) {
		if virtual {
			buf, err = n.root.FS.ReadFile(ctx, p)
		} else {
			buf, err = n.root.FS.ReadByIno(ctx, a.Ino)
		}
		if err != nil {
			if virtual && writable {
				buf, err = nil, nil // e.g. an .import file: nothing to read
			} else {
				return nil, 0, n.root.errno("open", p, err)
			}
		}
	}
	h := n.root.newHandle(n, a, buf, writable)
	h.virtual = virtual
	if flags&syscall.O_TRUNC != 0 && writable {
		h.dirty = true
	}
	if flags&syscall.O_APPEND != 0 {
		h.appendMode = true
	}
	// Every open works on its own snapshot. The kernel page cache is shared
	// by all opens of an inode, so with it enabled a reader could stitch
	// together pages from two versions. By default it is bypassed; with
	// PageCache set, plain readers use it (faster, but only close-to-open
	// consistent). Writers and virtual files never use it.
	var fuseFlags uint32
	if virtual || writable || !n.root.cfg.PageCache {
		fuseFlags = fuse.FOPEN_DIRECT_IO
	}
	return h, fuseFlags, 0
}

// ---------- file handles ----------

type handle struct {
	root       *Root
	node       *node
	mu         sync.Mutex
	attr       vfs.Attr
	buf        []byte
	dirty      bool
	writable   bool
	virtual    bool
	appendMode bool
	opened     time.Time
	touched    bool // written or truncated since open
}

var (
	_ fs.FileReader   = (*handle)(nil)
	_ fs.FileWriter   = (*handle)(nil)
	_ fs.FileFlusher  = (*handle)(nil)
	_ fs.FileFsyncer  = (*handle)(nil)
	_ fs.FileReleaser = (*handle)(nil)
)

func (r *Root) newHandle(n *node, a vfs.Attr, buf []byte, writable bool) *handle {
	h := &handle{root: r, node: n, attr: a, buf: buf, writable: writable, opened: time.Now()}
	r.mu.Lock()
	if r.open[a.Ino] == nil {
		r.open[a.Ino] = map[*handle]struct{}{}
	}
	r.open[a.Ino][h] = struct{}{}
	r.mu.Unlock()
	return h
}

func (h *handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if off >= int64(len(h.buf)) {
		return fuse.ReadResultData(nil), 0
	}
	end := off + int64(len(dest))
	if end > int64(len(h.buf)) {
		end = int64(len(h.buf))
	}
	// Copy: the buffer may change after we unlock.
	out := make([]byte, end-off)
	copy(out, h.buf[off:end])
	return fuse.ReadResultData(out), 0
}

func (h *handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.writable {
		return 0, syscall.EBADF
	}
	if h.appendMode {
		off = int64(len(h.buf))
	}
	end := off + int64(len(data))
	if end > int64(len(h.buf)) {
		if end > int64(cap(h.buf)) {
			nb := make([]byte, end, end+end/4)
			copy(nb, h.buf)
			h.buf = nb
		} else {
			h.buf = h.buf[:end]
		}
	}
	copy(h.buf[off:], data)
	h.dirty = true
	h.touched = true
	return uint32(len(data)), 0
}

func (h *handle) truncate(size int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.touched = true
	if int64(len(h.buf)) != size {
		h.buf = resize(h.buf, size)
		h.dirty = true
	} else if size == 0 {
		h.dirty = true
	}
}

func resize(b []byte, size int64) []byte {
	if int64(len(b)) >= size {
		return b[:size]
	}
	out := make([]byte, size)
	copy(out, b)
	return out
}

// commit writes the buffer to PostgreSQL in one transaction.
func (h *handle) commit(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.dirty {
		return 0
	}
	data := append([]byte(nil), h.buf...)
	var err error
	if h.virtual {
		err = h.root.FS.WriteFile(ctx, h.node.path(), data, h.attr.Mode, cred(ctx))
	} else {
		err = h.root.FS.WriteByIno(ctx, h.attr.Ino, data)
		if vfs.Errno(err) == syscall.ENOENT {
			err = nil // file was unlinked while open: its data is gone, as on any POSIX fs
		}
	}
	if err != nil {
		return h.root.errno("write", h.node.path(), err)
	}
	h.dirty = false
	if !h.virtual {
		// Drop cached attributes/pages so other processes see the new size
		// immediately. Done asynchronously: notifications must not be sent
		// from inside a request handler for the same inode.
		go h.node.NotifyContent(0, 0)
	}
	return 0
}

func (h *handle) Flush(ctx context.Context) syscall.Errno { return h.commit(ctx) }

func (h *handle) Fsync(ctx context.Context, flags uint32) syscall.Errno { return h.commit(ctx) }

func (h *handle) Release(ctx context.Context) syscall.Errno {
	errno := h.commit(ctx)
	h.root.mu.Lock()
	if m := h.root.open[h.attr.Ino]; m != nil {
		delete(m, h)
		if len(m) == 0 {
			delete(h.root.open, h.attr.Ino)
		}
	}
	h.root.mu.Unlock()
	return errno
}
