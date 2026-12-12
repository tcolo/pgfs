// Package vfs exposes a pgfs store as a path-based filesystem. Real files
// live in the node table; dot-directories at the root are virtual views:
//
//	/.history/<path>/<version>   past versions of a file (read-only)
//	/.log/<id>-<op>/{info,before,after}
//	/.savepoints/<name>/info     mkdir creates, rmdir deletes
//	/.undo/<savepoint|log-ID>    read = preview, write "apply" = undo
//	/.tables/<schema>/<table>/   data-first access to ordinary tables
//
// The FUSE adapter is a thin layer on top of this package, so everything
// here can be tested without mounting.
package vfs

import (
	"context"
	"errors"
	"hash/fnv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tcolo/pgfs/internal/store"
)

// Kind is the file type of an entry.
type Kind int

const (
	Dir Kind = iota
	File
	Symlink
)

// Attr is what Stat returns.
type Attr struct {
	Kind     Kind
	Mode     uint32 // permission bits only
	Size     uint64
	Mtime    time.Time
	Ctime    time.Time
	UID, GID uint32
	Ino      uint64
}

// Entry is one directory entry.
type Entry struct {
	Name string
	Kind Kind
	Ino  uint64
}

// Cred identifies the caller (used as owner of new files).
type Cred struct{ UID, GID uint32 }

// SetAttr carries optional attribute changes.
type SetAttr = store.SetAttr

// Reserved names at the root that are served virtually.
const (
	HistoryDir    = ".history"
	LogDir        = ".log"
	SavepointsDir = ".savepoints"
	UndoDir       = ".undo"
	TablesDir     = ".tables"
)

// provider serves one virtual subtree. Paths are relative to the subtree root.
type provider interface {
	stat(ctx context.Context, rel []string) (Attr, error)
	readDir(ctx context.Context, rel []string) ([]Entry, error)
	readFile(ctx context.Context, rel []string) ([]byte, error)
}

type writer interface {
	// writeFile is called with the complete new content when a handle is flushed.
	writeFile(ctx context.Context, rel []string, data []byte) error
	// canCreate reports whether a new file may be created at rel (content arrives later).
	canCreate(ctx context.Context, rel []string) error
}
type mkdirer interface {
	mkdir(ctx context.Context, rel []string) error
}
type rmdirer interface {
	rmdir(ctx context.Context, rel []string) error
}
type remover interface {
	remove(ctx context.Context, rel []string) error
}

// FS is the router.
type FS struct {
	S       *store.Store
	virtual map[string]provider
	start   time.Time

	cacheMu sync.Mutex
	cache   map[string]cached
}

type cached struct {
	data []byte
	at   time.Time
}

const virtualCacheTTL = 2 * time.Second

// Options selects which virtual directories are enabled.
type Options struct {
	NoTables bool
}

// New builds a filesystem over s.
func New(s *store.Store, opt Options) *FS {
	f := &FS{S: s, start: time.Now(), cache: map[string]cached{}}
	f.virtual = map[string]provider{
		HistoryDir:    &historyFS{f},
		LogDir:        &logFS{f},
		SavepointsDir: &savepointFS{f},
		UndoDir:       &undoFS{f},
	}
	if !opt.NoTables {
		f.virtual[TablesDir] = &tablesFS{f}
	}
	return f
}

// IsVirtual reports whether p lies inside a virtual directory.
func (f *FS) IsVirtual(p string) bool {
	c := store.SplitPath(p)
	return len(c) > 0 && f.virtual[c[0]] != nil
}

func (f *FS) route(p string) (provider, []string, bool) {
	c := store.SplitPath(p)
	if len(c) > 0 {
		if v := f.virtual[c[0]]; v != nil {
			return v, c[1:], true
		}
	}
	return nil, c, false
}

// virtualIno derives a stable inode number for a virtual path. Real nodes use
// their row id, which is far below 2^62.
func virtualIno(p string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(p))
	return h.Sum64()&^(3<<62) | 1<<62
}

func nodeAttr(n store.Node) Attr {
	a := Attr{Mode: n.Mode, Size: uint64(n.Size), Mtime: n.Mtime, Ctime: n.Ctime, UID: n.UID, GID: n.GID, Ino: uint64(n.ID)}
	switch n.Kind {
	case store.KindDir:
		a.Kind = Dir
	case store.KindSymlink:
		a.Kind = Symlink
	default:
		a.Kind = File
	}
	return a
}

func (f *FS) dirAttr(p string, mode uint32) Attr {
	return Attr{Kind: Dir, Mode: mode, Mtime: f.start, Ctime: f.start, Ino: virtualIno(p)}
}

func (f *FS) fileAttr(p string, mode uint32, size int, mtime time.Time) Attr {
	if mtime.IsZero() {
		mtime = f.start
	}
	return Attr{Kind: File, Mode: mode, Size: uint64(size), Mtime: mtime, Ctime: mtime, Ino: virtualIno(p)}
}

// cachedRead memoises generated content briefly so that the stat + read
// pair issued by most tools runs the query only once.
func (f *FS) cachedRead(key string, gen func() ([]byte, error)) ([]byte, error) {
	f.cacheMu.Lock()
	if c, ok := f.cache[key]; ok && time.Since(c.at) < virtualCacheTTL {
		f.cacheMu.Unlock()
		return c.data, nil
	}
	f.cacheMu.Unlock()
	data, err := gen()
	if err != nil {
		return nil, err
	}
	f.cacheMu.Lock()
	if len(f.cache) > 512 {
		f.cache = map[string]cached{}
	}
	f.cache[key] = cached{data, time.Now()}
	f.cacheMu.Unlock()
	return data, nil
}

func (f *FS) invalidate() {
	f.cacheMu.Lock()
	f.cache = map[string]cached{}
	f.cacheMu.Unlock()
}

// Stat returns the attributes of p.
func (f *FS) Stat(ctx context.Context, p string) (Attr, error) {
	if v, rel, ok := f.route(p); ok {
		return v.stat(ctx, rel)
	}
	n, err := f.S.Lookup(ctx, p)
	if err != nil {
		return Attr{}, err
	}
	return nodeAttr(n), nil
}

// ReadDir lists directory p.
func (f *FS) ReadDir(ctx context.Context, p string) ([]Entry, error) {
	if v, rel, ok := f.route(p); ok {
		return v.readDir(ctx, rel)
	}
	n, err := f.S.Lookup(ctx, p)
	if err != nil {
		return nil, err
	}
	if n.Kind != store.KindDir {
		return nil, syscall.ENOTDIR
	}
	kids, err := f.S.Children(ctx, n.ID)
	if err != nil {
		return nil, err
	}
	var out []Entry
	if n.ID == store.RootID {
		for _, name := range []string{HistoryDir, LogDir, SavepointsDir, UndoDir, TablesDir} {
			if f.virtual[name] != nil {
				out = append(out, Entry{Name: name, Kind: Dir, Ino: virtualIno("/" + name)})
			}
		}
	}
	for _, k := range kids {
		if n.ID == store.RootID && f.virtual[k.Name] != nil {
			continue // shadowed by a virtual directory
		}
		out = append(out, Entry{Name: k.Name, Kind: nodeAttr(k).Kind, Ino: uint64(k.ID)})
	}
	return out, nil
}

// ReadFile returns the content of file p.
func (f *FS) ReadFile(ctx context.Context, p string) ([]byte, error) {
	if v, rel, ok := f.route(p); ok {
		return v.readFile(ctx, rel)
	}
	n, err := f.S.Lookup(ctx, p)
	if err != nil {
		return nil, err
	}
	switch n.Kind {
	case store.KindDir:
		return nil, syscall.EISDIR
	case store.KindSymlink:
		return nil, syscall.EINVAL
	}
	return f.S.Content(ctx, n.ID)
}

// CreateFile creates an empty file at p (O_CREAT|O_EXCL semantics for real
// files). For virtual writable files nothing is stored until WriteFile.
func (f *FS) CreateFile(ctx context.Context, p string, mode uint32, cred Cred) (Attr, error) {
	if v, rel, ok := f.route(p); ok {
		w, ok := v.(writer)
		if !ok {
			return Attr{}, syscall.EROFS
		}
		if err := w.canCreate(ctx, rel); err != nil {
			return Attr{}, err
		}
		return f.fileAttr(p, 0o644, 0, time.Now()), nil
	}
	n, err := f.S.Create(ctx, p, store.CreateSpec{Kind: store.KindFile, Mode: mode & 0o7777, UID: cred.UID, GID: cred.GID})
	if err != nil {
		return Attr{}, err
	}
	return nodeAttr(n), nil
}

// WriteFile atomically replaces the content of p (creating a real file if needed).
func (f *FS) WriteFile(ctx context.Context, p string, data []byte, mode uint32, cred Cred) error {
	defer f.invalidate()
	if v, rel, ok := f.route(p); ok {
		w, ok := v.(writer)
		if !ok {
			return syscall.EROFS
		}
		return w.writeFile(ctx, rel, data)
	}
	return f.S.WriteFile(ctx, p, data, mode&0o7777, cred.UID, cred.GID)
}

// IsVirtualIno reports whether ino was derived from a virtual path.
func (f *FS) IsVirtualIno(ino uint64) bool { return ino >= 1<<62 }

// IsRealIno reports whether ino belongs to a row of the node table.
func IsRealIno(ino uint64) bool { return ino != 0 && ino < 1<<62 }

// WriteByIno replaces the content of the real file with inode number ino.
func (f *FS) WriteByIno(ctx context.Context, ino uint64, data []byte) error {
	defer f.invalidate()
	if !IsRealIno(ino) {
		return syscall.EINVAL
	}
	return f.S.WriteByID(ctx, int64(ino), data)
}

// ReadByIno returns the content of the real file with inode number ino.
func (f *FS) ReadByIno(ctx context.Context, ino uint64) ([]byte, error) {
	if !IsRealIno(ino) {
		return nil, syscall.EINVAL
	}
	return f.S.Content(ctx, int64(ino))
}

// Mkdir creates a directory.
func (f *FS) Mkdir(ctx context.Context, p string, mode uint32, cred Cred) error {
	defer f.invalidate()
	if v, rel, ok := f.route(p); ok {
		if len(rel) == 0 {
			return syscall.EEXIST
		}
		m, ok := v.(mkdirer)
		if !ok {
			return syscall.EROFS
		}
		return m.mkdir(ctx, rel)
	}
	_, err := f.S.Create(ctx, p, store.CreateSpec{Kind: store.KindDir, Mode: mode & 0o7777, UID: cred.UID, GID: cred.GID})
	return err
}

// Remove unlinks a file or symlink.
func (f *FS) Remove(ctx context.Context, p string) error {
	defer f.invalidate()
	if v, rel, ok := f.route(p); ok {
		r, ok := v.(remover)
		if !ok {
			return syscall.EROFS
		}
		return r.remove(ctx, rel)
	}
	return f.S.Remove(ctx, p, false)
}

// Rmdir removes an empty directory.
func (f *FS) Rmdir(ctx context.Context, p string) error {
	defer f.invalidate()
	if v, rel, ok := f.route(p); ok {
		if len(rel) == 0 {
			return syscall.EBUSY
		}
		r, ok := v.(rmdirer)
		if !ok {
			return syscall.EROFS
		}
		return r.rmdir(ctx, rel)
	}
	return f.S.Remove(ctx, p, true)
}

// Rename moves a real file or directory. Virtual paths cannot be renamed.
func (f *FS) Rename(ctx context.Context, oldp, newp string, noReplace bool) error {
	defer f.invalidate()
	if f.IsVirtual(oldp) || f.IsVirtual(newp) {
		return syscall.EXDEV
	}
	return f.S.Rename(ctx, oldp, newp, noReplace)
}

// Symlink creates a symbolic link at p pointing to target.
func (f *FS) Symlink(ctx context.Context, target, p string, cred Cred) (Attr, error) {
	defer f.invalidate()
	if f.IsVirtual(p) {
		return Attr{}, syscall.EROFS
	}
	n, err := f.S.Create(ctx, p, store.CreateSpec{Kind: store.KindSymlink, Mode: 0o777, UID: cred.UID, GID: cred.GID, Target: target})
	if err != nil {
		return Attr{}, err
	}
	return nodeAttr(n), nil
}

// Readlink returns the target of symlink p.
func (f *FS) Readlink(ctx context.Context, p string) (string, error) {
	if f.IsVirtual(p) {
		return "", syscall.EINVAL
	}
	n, err := f.S.Lookup(ctx, p)
	if err != nil {
		return "", err
	}
	if n.Kind != store.KindSymlink {
		return "", syscall.EINVAL
	}
	return n.Target, nil
}

// SetAttr changes attributes of a real node. Truncating a virtual writable
// file is accepted (its content arrives with the next write).
func (f *FS) SetAttr(ctx context.Context, p string, a SetAttr) error {
	defer f.invalidate()
	if v, rel, ok := f.route(p); ok {
		if _, w := v.(writer); w && a.Mode == nil && a.UID == nil && a.GID == nil {
			return nil
		}
		_ = rel
		return syscall.EROFS
	}
	return f.S.SetAttr(ctx, p, a)
}

// Errno converts an error from this package into a syscall errno.
func Errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var e syscall.Errno
	if errors.As(err, &e) {
		return e
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return syscall.EINTR
	}
	return syscall.EIO
}

func join(rel []string) string { return strings.Join(rel, "/") }

// EntryAttr is a directory entry together with its attributes.
type EntryAttr struct {
	Name string
	Attr Attr
}

// dirAttrser is implemented by providers that can list a directory with
// attributes more cheaply than one Stat per entry.
type dirAttrser interface {
	readDirAttrs(ctx context.Context, rel []string) ([]EntryAttr, bool, error)
}

// ReadDirPlus lists directory p with the attributes of every entry. Real
// directories need one query; virtual ones fall back to Stat per entry
// unless their provider can do better.
func (f *FS) ReadDirPlus(ctx context.Context, p string) ([]EntryAttr, error) {
	if v, rel, ok := f.route(p); ok {
		if da, ok := v.(dirAttrser); ok {
			out, handled, err := da.readDirAttrs(ctx, rel)
			if handled || err != nil {
				return out, err
			}
		}
		ents, err := v.readDir(ctx, rel)
		if err != nil {
			return nil, err
		}
		base := strings.TrimSuffix(p, "/")
		out := make([]EntryAttr, 0, len(ents))
		for _, e := range ents {
			a, err := f.Stat(ctx, base+"/"+e.Name)
			if err != nil {
				continue // vanished or unreadable: leave it out
			}
			out = append(out, EntryAttr{Name: e.Name, Attr: a})
		}
		return out, nil
	}
	n, err := f.S.Lookup(ctx, p)
	if err != nil {
		return nil, err
	}
	if n.Kind != store.KindDir {
		return nil, syscall.ENOTDIR
	}
	kids, err := f.S.Children(ctx, n.ID)
	if err != nil {
		return nil, err
	}
	var out []EntryAttr
	if n.ID == store.RootID {
		for _, name := range []string{HistoryDir, LogDir, SavepointsDir, UndoDir, TablesDir} {
			if v := f.virtual[name]; v != nil {
				a, err := v.stat(ctx, nil)
				if err == nil {
					out = append(out, EntryAttr{Name: name, Attr: a})
				}
			}
		}
	}
	for _, k := range kids {
		if n.ID == store.RootID && f.virtual[k.Name] != nil {
			continue
		}
		out = append(out, EntryAttr{Name: k.Name, Attr: nodeAttr(k)})
	}
	return out, nil
}
