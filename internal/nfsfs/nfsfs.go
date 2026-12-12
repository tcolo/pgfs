// Package nfsfs serves a vfs.FS over NFSv3, so macOS (and any other NFS
// client) can mount pgfs without a kernel extension.
//
// NFS has no open/close: every WRITE RPC arrives on its own. Committing each
// one would rewrite the whole file in PostgreSQL per chunk, so writes are
// collected in a per-file buffer (the stager) and committed in a single
// transaction once the file has been idle for FlushAfter. The NFS client
// sees its own writes immediately; other clients see the file change
// atomically from the old to the new version at commit time.
package nfsfs

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	nfs "github.com/willscott/go-nfs"
	nfsfile "github.com/willscott/go-nfs/file"
	"github.com/willscott/go-nfs/helpers"

	"github.com/tcolo/pgfs/internal/vfs"
)

// Config controls the NFS server.
type Config struct {
	FlushAfter    time.Duration // commit a file after this much write inactivity (default 500ms)
	CacheTTL      time.Duration // reuse file content read from PostgreSQL for this long (default 1s)
	StoreMetadata bool          // store macOS .DS_Store and ._* files in PostgreSQL (default: keep them in memory)
	ReadOnly      bool          // refuse all writes on the server side
	Cred          vfs.Cred      // owner of new files (NFS AUTH_NULL carries no user)
	Logger        *log.Logger
}

// Server is a running NFS server.
type Server struct {
	FS       *FS
	listener net.Listener
	done     chan struct{}
}

// Serve starts an NFSv3 server for f on addr ("127.0.0.1:0" picks a port).
func Serve(addr string, f *vfs.FS, cfg Config) (*Server, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	fs := New(f, cfg)
	nfs.Log.SetLevel(nfs.WarnLevel) // go-nfs logs every request at info level
	handler := helpers.NewCachingHandler(&authHandler{helpers.NewNullAuthHandler(fs)}, 1<<16)
	s := &Server{FS: fs, listener: l, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		_ = nfs.Serve(l, handler)
	}()
	return s, nil
}

// Port returns the TCP port the server listens on.
func (s *Server) Port() int { return s.listener.Addr().(*net.TCPAddr).Port }

// Addr returns the listen address.
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Close commits pending writes and stops the server.
func (s *Server) Close() error {
	s.FS.Close()
	err := s.listener.Close()
	<-s.done
	return err
}

// authHandler adds filesystem statistics (for df / Finder) to the null-auth handler.
type authHandler struct{ nfs.Handler }

func (h *authHandler) FSStat(ctx context.Context, f billy.Filesystem, s *nfs.FSStat) error {
	const big = 1 << 42
	s.TotalSize, s.FreeSize, s.AvailableSize = big, big, big
	s.TotalFiles, s.FreeFiles, s.AvailableFiles = 1<<32, 1<<31, 1<<31
	return nil
}

// ---------- billy.Filesystem ----------

// FS adapts vfs.FS to billy.Filesystem (and billy.Change) for go-nfs.
type FS struct {
	v   *vfs.FS
	cfg Config
	log *log.Logger

	mu      sync.Mutex
	staged  map[string]*entry // path -> buffered content
	stop    chan struct{}
	stopped chan struct{}
}

type entry struct {
	mu        sync.Mutex
	path      string
	ino       uint64 // real node id; 0 for virtual and in-memory files
	virtual   bool   // lives in a virtual directory (.undo, .tables, ...)
	memory    bool   // macOS metadata kept only in memory
	attr      vfs.Attr
	buf       []byte
	dirty     bool
	loadedAt  time.Time
	lastWrite time.Time
}

var (
	_ billy.Filesystem = (*FS)(nil)
	_ billy.Change     = (*FS)(nil)
)

// New wraps f. Call Close to commit pending writes.
func New(f *vfs.FS, cfg Config) *FS {
	if cfg.FlushAfter <= 0 {
		cfg.FlushAfter = 500 * time.Millisecond
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	fs := &FS{v: f, cfg: cfg, log: cfg.Logger, staged: map[string]*entry{},
		stop: make(chan struct{}), stopped: make(chan struct{})}
	go fs.flusher()
	return fs
}

// Close commits everything that is still buffered.
func (fs *FS) Close() {
	select {
	case <-fs.stop:
		return
	default:
	}
	close(fs.stop)
	<-fs.stopped
	fs.FlushAll()
}

func clean(p string) string {
	p = path.Clean("/" + p)
	return p
}

func isMetadata(p string) bool {
	base := path.Base(p)
	return base == ".DS_Store" || strings.HasPrefix(base, "._") || base == ".localized" ||
		base == ".Spotlight-V100" || base == ".Trashes" || base == ".fseventsd"
}

func (fs *FS) memoryPath(p string) bool { return !fs.cfg.StoreMetadata && isMetadata(p) }

func ctx() context.Context { return context.Background() }

// toOS maps errors to what go-nfs understands (os.Err* sentinels).
func toOS(err error) error {
	if err == nil {
		return nil
	}
	switch vfs.Errno(err) {
	case syscall.ENOENT:
		return os.ErrNotExist
	case syscall.EEXIST:
		return os.ErrExist
	case syscall.EACCES, syscall.EPERM, syscall.EROFS:
		return os.ErrPermission
	}
	return err
}

// ---------- the stager ----------

func (fs *FS) lookupStaged(p string) *entry {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.staged[p]
}

// load returns the staged entry for file p, reading it from PostgreSQL if
// it is not buffered or the cached copy is stale.
func (fs *FS) load(p string, create bool) (*entry, error) {
	fs.mu.Lock()
	e := fs.staged[p]
	fs.mu.Unlock()
	if e != nil {
		e.mu.Lock()
		fresh := e.dirty || e.memory || time.Since(e.loadedAt) < fs.cfg.CacheTTL
		e.mu.Unlock()
		if fresh {
			return e, nil
		}
	}
	if fs.memoryPath(p) {
		if !create {
			return nil, os.ErrNotExist
		}
		now := time.Now()
		e = &entry{path: p, memory: true, attr: vfs.Attr{Kind: vfs.File, Mode: 0o644, Mtime: now, Ctime: now,
			UID: fs.cfg.Cred.UID, GID: fs.cfg.Cred.GID}, loadedAt: now}
		fs.put(e)
		return e, nil
	}
	a, err := fs.v.Stat(ctx(), p)
	if err != nil {
		return nil, toOS(err)
	}
	if a.Kind != vfs.File {
		return nil, os.ErrInvalid
	}
	virtual := fs.v.IsVirtual(p)
	var data []byte
	if virtual {
		data, err = fs.v.ReadFile(ctx(), p)
		if err != nil {
			data = nil // e.g. .import files: write-only
		}
	} else {
		data, err = fs.v.ReadByIno(ctx(), a.Ino)
		if err != nil {
			return nil, toOS(err)
		}
	}
	e = &entry{path: p, virtual: virtual, attr: a, buf: data, loadedAt: time.Now()}
	if !virtual {
		e.ino = a.Ino
	}
	fs.put(e)
	return e, nil
}

func (fs *FS) put(e *entry) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if old := fs.staged[e.path]; old != nil {
		old.mu.Lock()
		dirty := old.dirty
		old.mu.Unlock()
		if dirty {
			return // never replace unflushed data
		}
	}
	fs.staged[e.path] = e
}

func (fs *FS) drop(p string, prefix bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for k := range fs.staged {
		if k == p || (prefix && strings.HasPrefix(k, strings.TrimSuffix(p, "/")+"/")) {
			delete(fs.staged, k)
		}
	}
}

func (fs *FS) flusher() {
	defer close(fs.stopped)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-fs.stop:
			return
		case <-tick.C:
			fs.flushIdle()
		}
	}
}

func (fs *FS) flushIdle() {
	fs.mu.Lock()
	var due []*entry
	for k, e := range fs.staged {
		e.mu.Lock()
		switch {
		case e.dirty && time.Since(e.lastWrite) >= fs.cfg.FlushAfter:
			due = append(due, e)
		case !e.dirty && !e.memory && time.Since(e.loadedAt) > 4*fs.cfg.CacheTTL:
			delete(fs.staged, k) // drop clean cache entries
		}
		e.mu.Unlock()
	}
	fs.mu.Unlock()
	for _, e := range due {
		fs.commit(e)
	}
}

// FlushAll commits every dirty file now.
func (fs *FS) FlushAll() {
	fs.flushMatching(func(string) bool { return true })
}

func (fs *FS) flushMatching(match func(string) bool) {
	fs.mu.Lock()
	var due []*entry
	for k, e := range fs.staged {
		if match(k) {
			due = append(due, e)
		}
	}
	fs.mu.Unlock()
	for _, e := range due {
		fs.commit(e)
	}
}

func (fs *FS) flushPath(p string, prefix bool) {
	p = clean(p)
	fs.flushMatching(func(k string) bool {
		return k == p || (prefix && strings.HasPrefix(k, strings.TrimSuffix(p, "/")+"/"))
	})
}

func (fs *FS) commit(e *entry) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.dirty || e.memory {
		return
	}
	data := append([]byte(nil), e.buf...)
	var err error
	if e.virtual {
		err = fs.v.WriteFile(ctx(), e.path, data, 0o644, fs.cfg.Cred)
	} else {
		err = fs.v.WriteByIno(ctx(), e.ino, data)
		if vfs.Errno(err) == syscall.ENOENT {
			err = nil // deleted meanwhile
		}
	}
	e.dirty = false
	e.loadedAt = time.Time{} // force a re-read next time
	if err != nil {
		// NFS has already acknowledged the write; all we can do is report it.
		fs.log.Printf("pgfs: nfs: committing %s failed: %v (write discarded)", e.path, err)
	}
}

// ---------- billy.Basic ----------

func (fs *FS) Create(filename string) (billy.File, error) {
	return fs.OpenFile(filename, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}

func (fs *FS) Open(filename string) (billy.File, error) {
	return fs.OpenFile(filename, os.O_RDONLY, 0)
}

func (fs *FS) OpenFile(filename string, flag int, perm os.FileMode) (billy.File, error) {
	p := clean(filename)
	if flag&os.O_CREATE != 0 && !fs.memoryPath(p) {
		if _, err := fs.Stat(p); errors.Is(err, os.ErrNotExist) {
			// NFS clients send the final mode in a follow-up SETATTR; apply the
			// usual 022 umask so that call is normally a no-op.
			a, err := fs.v.CreateFile(ctx(), p, uint32(perm.Perm())&^0o022, fs.cfg.Cred)
			if err != nil {
				return nil, toOS(err)
			}
			if fs.v.IsVirtual(p) {
				// Virtual targets (a new row, an import) exist only once written.
				now := time.Now()
				fs.put(&entry{path: p, virtual: true, attr: a, buf: nil, loadedAt: now, lastWrite: now})
			}
		}
	}
	e, err := fs.load(p, flag&os.O_CREATE != 0)
	if err != nil {
		return nil, err
	}
	if flag&os.O_TRUNC != 0 && flag&(os.O_WRONLY|os.O_RDWR) != 0 {
		e.truncate(0)
	}
	return &file{fs: fs, e: e, name: p, flag: flag}, nil
}

func (fs *FS) Stat(filename string) (os.FileInfo, error) { return fs.Lstat(filename) }

func (fs *FS) Lstat(filename string) (os.FileInfo, error) {
	p := clean(filename)
	if e := fs.lookupStaged(p); e != nil {
		e.mu.Lock()
		pending := e.dirty || e.memory || (e.virtual && e.buf == nil && time.Since(e.loadedAt) < fs.cfg.FlushAfter*4)
		a := e.attr
		a.Size = uint64(len(e.buf))
		if e.dirty {
			a.Mtime = e.lastWrite
		}
		e.mu.Unlock()
		if pending {
			return &info{name: path.Base(p), a: a}, nil
		}
	}
	if fs.memoryPath(p) {
		return nil, os.ErrNotExist
	}
	a, err := fs.v.Stat(ctx(), p)
	if err != nil {
		return nil, toOS(err)
	}
	return &info{name: path.Base(p), a: a}, nil
}

func (fs *FS) Rename(oldpath, newpath string) error {
	op, np := clean(oldpath), clean(newpath)
	if fs.memoryPath(op) || fs.memoryPath(np) {
		return fs.renameMemory(op, np)
	}
	fs.flushPath(op, true)
	fs.flushPath(np, false)
	err := fs.v.Rename(ctx(), op, np, false)
	fs.drop(op, true)
	fs.drop(np, true)
	return toOS(err)
}

// renameMemory handles renames involving in-memory metadata files.
func (fs *FS) renameMemory(op, np string) error {
	src := fs.lookupStaged(op)
	if src == nil || !src.memory {
		if fs.memoryPath(np) && !fs.memoryPath(op) {
			return os.ErrPermission
		}
		return os.ErrNotExist
	}
	src.mu.Lock()
	data := append([]byte(nil), src.buf...)
	src.mu.Unlock()
	fs.drop(op, false)
	if fs.memoryPath(np) {
		now := time.Now()
		fs.mu.Lock()
		fs.staged[np] = &entry{path: np, memory: true, buf: data, loadedAt: now,
			attr: vfs.Attr{Kind: vfs.File, Mode: 0o644, Mtime: now, Ctime: now, UID: fs.cfg.Cred.UID, GID: fs.cfg.Cred.GID}}
		fs.mu.Unlock()
		return nil
	}
	return toOS(fs.v.WriteFile(ctx(), np, data, 0o644, fs.cfg.Cred))
}

func (fs *FS) Remove(filename string) error {
	p := clean(filename)
	if e := fs.lookupStaged(p); e != nil && e.memory {
		fs.drop(p, false)
		return nil
	}
	if fs.memoryPath(p) {
		return os.ErrNotExist
	}
	a, err := fs.v.Stat(ctx(), p)
	if err != nil {
		fs.drop(p, false)
		return toOS(err)
	}
	if a.Kind == vfs.Dir {
		err = fs.v.Rmdir(ctx(), p)
	} else {
		err = fs.v.Remove(ctx(), p)
	}
	if err == nil {
		fs.drop(p, true)
	}
	return toOS(err)
}

func (fs *FS) Join(elem ...string) string { return path.Join(elem...) }

// ---------- billy.TempFile / Dir / Symlink / Chroot ----------

func (fs *FS) TempFile(dir, prefix string) (billy.File, error) { return nil, billy.ErrNotSupported }

func (fs *FS) ReadDir(dirname string) ([]os.FileInfo, error) {
	p := clean(dirname)
	fs.flushPath(p, true) // listings show committed sizes
	ents, err := fs.v.ReadDirPlus(ctx(), p)
	if err != nil {
		return nil, toOS(err)
	}
	out := make([]os.FileInfo, 0, len(ents))
	for _, e := range ents {
		out = append(out, &info{name: e.Name, a: e.Attr})
	}
	// In-memory metadata files and pending virtual creates are listed too.
	fs.mu.Lock()
	for k, e := range fs.staged {
		if path.Dir(k) != p {
			continue
		}
		e.mu.Lock()
		show := e.memory
		a := e.attr
		a.Size = uint64(len(e.buf))
		e.mu.Unlock()
		if show {
			out = append(out, &info{name: path.Base(k), a: a})
		}
	}
	fs.mu.Unlock()
	return out, nil
}

func (fs *FS) MkdirAll(filename string, perm os.FileMode) error {
	p := clean(filename)
	parts := strings.Split(strings.Trim(p, "/"), "/")
	cur := ""
	for _, part := range parts {
		if part == "" {
			continue
		}
		cur += "/" + part
		a, err := fs.v.Stat(ctx(), cur)
		if err == nil {
			if a.Kind != vfs.Dir {
				return syscall.ENOTDIR
			}
			continue
		}
		if vfs.Errno(err) != syscall.ENOENT {
			return toOS(err)
		}
		if err := fs.v.Mkdir(ctx(), cur, uint32(perm.Perm()), fs.cfg.Cred); err != nil {
			return toOS(err)
		}
	}
	return nil
}

func (fs *FS) Symlink(target, link string) error {
	_, err := fs.v.Symlink(ctx(), target, clean(link), fs.cfg.Cred)
	return toOS(err)
}

func (fs *FS) Readlink(link string) (string, error) {
	t, err := fs.v.Readlink(ctx(), clean(link))
	return t, toOS(err)
}

func (fs *FS) Chroot(string) (billy.Filesystem, error) { return nil, billy.ErrNotSupported }

func (fs *FS) Root() string { return "/" }

// Capabilities tells go-nfs what this filesystem supports.
func (fs *FS) Capabilities() billy.Capability {
	if fs.cfg.ReadOnly {
		return billy.ReadCapability | billy.SeekCapability
	}
	return billy.WriteCapability | billy.ReadCapability | billy.ReadAndWriteCapability |
		billy.SeekCapability | billy.TruncateCapability
}

// ---------- billy.Change ----------

func (fs *FS) Chmod(name string, mode os.FileMode) error {
	p := clean(name)
	if fs.memoryPath(p) {
		return nil
	}
	m := uint32(mode.Perm())
	return toOS(fs.v.SetAttr(ctx(), p, vfs.SetAttr{Mode: &m}))
}

func (fs *FS) Lchown(name string, uid, gid int) error { return fs.Chown(name, uid, gid) }

func (fs *FS) Chown(name string, uid, gid int) error {
	p := clean(name)
	if fs.memoryPath(p) {
		return nil
	}
	u, g := uint32(uid), uint32(gid)
	return toOS(fs.v.SetAttr(ctx(), p, vfs.SetAttr{UID: &u, GID: &g}))
}

func (fs *FS) Chtimes(name string, atime, mtime time.Time) error {
	p := clean(name)
	if fs.memoryPath(p) {
		return nil
	}
	fs.flushPath(p, false) // a commit would overwrite the new mtime
	return toOS(fs.v.SetAttr(ctx(), p, vfs.SetAttr{Mtime: &mtime}))
}

// ---------- file ----------

type file struct {
	fs     *FS
	e      *entry
	name   string
	flag   int
	pos    int64
	closed bool
}

func (f *file) Name() string { return f.name }

func (f *file) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	f.e.mu.Lock()
	defer f.e.mu.Unlock()
	if off >= int64(len(f.e.buf)) {
		return 0, io.EOF
	}
	n := copy(p, f.e.buf[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *file) Write(p []byte) (int, error) {
	if f.flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return 0, os.ErrPermission
	}
	if f.flag&os.O_APPEND != 0 {
		f.e.mu.Lock()
		f.pos = int64(len(f.e.buf))
		f.e.mu.Unlock()
	}
	n := f.e.writeAt(p, f.pos)
	f.pos += int64(n)
	return n, nil
}

func (f *file) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		f.pos = offset
	case io.SeekCurrent:
		f.pos += offset
	case io.SeekEnd:
		f.e.mu.Lock()
		f.pos = int64(len(f.e.buf)) + offset
		f.e.mu.Unlock()
	}
	if f.pos < 0 {
		f.pos = 0
		return 0, os.ErrInvalid
	}
	return f.pos, nil
}

func (f *file) Close() error { f.closed = true; return nil }

func (f *file) Lock() error   { return nil }
func (f *file) Unlock() error { return nil }

func (f *file) Truncate(size int64) error {
	f.e.truncate(size)
	return nil
}

func (e *entry) writeAt(p []byte, off int64) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.virtual && !e.dirty && off == 0 {
		// Virtual files are replaced as a whole (a row, an import, an undo
		// command): a fresh write from the start discards generated content.
		e.buf = nil
	}
	end := off + int64(len(p))
	if end > int64(len(e.buf)) {
		if end > int64(cap(e.buf)) {
			nb := make([]byte, end, end+end/4)
			copy(nb, e.buf)
			e.buf = nb
		} else {
			e.buf = e.buf[:end]
		}
	}
	copy(e.buf[off:], p)
	e.dirty = !e.memory
	e.lastWrite = time.Now()
	return len(p)
}

func (e *entry) truncate(size int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if int64(len(e.buf)) >= size {
		e.buf = e.buf[:size]
	} else {
		nb := make([]byte, size)
		copy(nb, e.buf)
		e.buf = nb
	}
	e.dirty = !e.memory
	e.lastWrite = time.Now()
}

// ---------- os.FileInfo ----------

type info struct {
	name string
	a    vfs.Attr
}

func (i *info) Name() string { return i.name }
func (i *info) Size() int64  { return int64(i.a.Size) }
func (i *info) Mode() os.FileMode {
	m := os.FileMode(i.a.Mode & 0o777)
	switch i.a.Kind {
	case vfs.Dir:
		m |= os.ModeDir
	case vfs.Symlink:
		m |= os.ModeSymlink
	}
	return m
}
func (i *info) ModTime() time.Time { return i.a.Mtime }
func (i *info) IsDir() bool        { return i.a.Kind == vfs.Dir }
func (i *info) Sys() interface{} {
	nlink := uint32(1)
	if i.a.Kind == vfs.Dir {
		nlink = 2
	}
	uid, gid := i.a.UID, i.a.GID
	if uid == 0 && gid == 0 && (i.a.Ino >= 1<<62 || i.a.Ino == 1) { // virtual entries and the root row
		uid, gid = uint32(os.Getuid()), uint32(os.Getgid())
	}
	return &nfsfile.FileInfo{Nlink: nlink, UID: uid, GID: gid, Fileid: i.a.Ino}
}
