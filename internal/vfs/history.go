package vfs

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tcolo/pgfs/internal/store"
)

// ---------- .history ----------

type historyFS struct{ f *FS }

const versionTimeFormat = "20060102T150405.000000Z"

func versionName(v store.Version) string {
	return fmt.Sprintf("%s-v%d", v.Mtime.UTC().Format(versionTimeFormat), v.VID)
}

func parseVersionName(name string) (int64, bool) {
	i := strings.LastIndex(name, "-v")
	if i < 0 {
		return 0, false
	}
	vid, err := strconv.ParseInt(name[i+2:], 10, 64)
	return vid, err == nil && vid > 0
}

func (h *historyFS) findVersion(ctx context.Context, rel []string) (store.Version, bool, error) {
	if len(rel) < 2 {
		return store.Version{}, false, nil
	}
	vid, ok := parseVersionName(rel[len(rel)-1])
	if !ok {
		return store.Version{}, false, nil
	}
	vs, err := h.f.S.Versions(ctx, "/"+join(rel[:len(rel)-1]))
	if err != nil {
		return store.Version{}, false, err
	}
	for _, v := range vs {
		if v.VID == vid && versionName(v) == rel[len(rel)-1] {
			return v, true, nil
		}
	}
	return store.Version{}, false, nil
}

func (h *historyFS) stat(ctx context.Context, rel []string) (Attr, error) {
	full := "/" + HistoryDir + "/" + join(rel)
	if len(rel) == 0 {
		return h.f.dirAttr(full, 0o555), nil
	}
	if v, ok, err := h.findVersion(ctx, rel); err != nil {
		return Attr{}, err
	} else if ok {
		a := h.f.fileAttr(full, v.Mode&0o555, int(v.Size), v.Mtime)
		return a, nil
	}
	hasV, isDir, err := h.f.S.HistoryPathInfo(ctx, "/"+join(rel))
	if err != nil {
		return Attr{}, err
	}
	if !hasV && !isDir {
		return Attr{}, syscall.ENOENT
	}
	return h.f.dirAttr(full, 0o555), nil
}

func (h *historyFS) readDir(ctx context.Context, rel []string) ([]Entry, error) {
	p := "/" + join(rel)
	hasV, isDir, err := h.f.S.HistoryPathInfo(ctx, p)
	if err != nil {
		return nil, err
	}
	if !hasV && !isDir {
		if _, ok, _ := h.findVersion(ctx, rel); ok {
			return nil, syscall.ENOTDIR
		}
		return nil, syscall.ENOENT
	}
	var out []Entry
	if hasV {
		vs, err := h.f.S.Versions(ctx, p)
		if err != nil {
			return nil, err
		}
		for _, v := range vs {
			name := versionName(v)
			out = append(out, Entry{Name: name, Kind: File, Ino: virtualIno("/" + HistoryDir + p + "/" + name)})
		}
	}
	if isDir {
		names, err := h.f.S.HistoryChildren(ctx, p)
		if err != nil {
			return nil, err
		}
		for _, n := range names {
			out = append(out, Entry{Name: n, Kind: Dir, Ino: virtualIno("/" + HistoryDir + strings.TrimSuffix(p, "/") + "/" + n)})
		}
	}
	return out, nil
}

func (h *historyFS) readFile(ctx context.Context, rel []string) ([]byte, error) {
	v, ok, err := h.findVersion(ctx, rel)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, syscall.EISDIR
	}
	return h.f.S.VersionContent(ctx, v.VID)
}

// ---------- .log ----------

type logFS struct{ f *FS }

// LogListLimit is how many recent operations .log lists.
const LogListLimit = 1000

func logName(e store.LogEntry) string { return fmt.Sprintf("%08d-%s", e.ID, e.Op) }

func (l *logFS) entry(ctx context.Context, name string) (store.LogEntry, error) {
	i := strings.IndexByte(name, '-')
	if i <= 0 {
		return store.LogEntry{}, syscall.ENOENT
	}
	id, err := strconv.ParseInt(name[:i], 10, 64)
	if err != nil {
		return store.LogEntry{}, syscall.ENOENT
	}
	e, err := l.f.S.LogEntryByID(ctx, id)
	if err != nil {
		return e, err
	}
	if logName(e) != name {
		return e, syscall.ENOENT
	}
	return e, nil
}

func (l *logFS) files(e store.LogEntry) []string {
	out := []string{"info"}
	if e.VIDBefore != 0 {
		out = append(out, "before")
	}
	if e.Op != "delete" {
		out = append(out, "after")
	}
	return out
}

func (l *logFS) stat(ctx context.Context, rel []string) (Attr, error) {
	full := "/" + LogDir + "/" + join(rel)
	switch len(rel) {
	case 0:
		return l.f.dirAttr(full, 0o555), nil
	case 1:
		e, err := l.entry(ctx, rel[0])
		if err != nil {
			return Attr{}, err
		}
		a := l.f.dirAttr(full, 0o555)
		a.Mtime, a.Ctime = e.At, e.At
		return a, nil
	case 2:
		data, err := l.readFile(ctx, rel)
		if err != nil {
			return Attr{}, err
		}
		e, _ := l.entry(ctx, rel[0])
		return l.f.fileAttr(full, 0o444, len(data), e.At), nil
	}
	return Attr{}, syscall.ENOENT
}

func (l *logFS) readDir(ctx context.Context, rel []string) ([]Entry, error) {
	switch len(rel) {
	case 0:
		es, err := l.f.S.Log(ctx, LogListLimit)
		if err != nil {
			return nil, err
		}
		out := make([]Entry, len(es))
		for i, e := range es {
			out[i] = Entry{Name: logName(e), Kind: Dir, Ino: virtualIno("/" + LogDir + "/" + logName(e))}
		}
		return out, nil
	case 1:
		e, err := l.entry(ctx, rel[0])
		if err != nil {
			return nil, err
		}
		var out []Entry
		for _, name := range l.files(e) {
			out = append(out, Entry{Name: name, Kind: File, Ino: virtualIno("/" + LogDir + "/" + rel[0] + "/" + name)})
		}
		return out, nil
	}
	return nil, syscall.ENOTDIR
}

func (l *logFS) readFile(ctx context.Context, rel []string) ([]byte, error) {
	if len(rel) != 2 {
		return nil, syscall.EISDIR
	}
	return l.f.cachedRead("/"+LogDir+"/"+join(rel), func() ([]byte, error) {
		e, err := l.entry(ctx, rel[0])
		if err != nil {
			return nil, err
		}
		switch rel[1] {
		case "info":
			return []byte(FormatLogEntry(e)), nil
		case "before":
			if e.VIDBefore == 0 {
				return nil, syscall.ENOENT
			}
			return l.f.S.LogBefore(ctx, e)
		case "after":
			if e.Op == "delete" {
				return nil, syscall.ENOENT
			}
			b, err := l.f.S.LogAfter(ctx, e)
			if b == nil && err == nil {
				b = []byte{}
			}
			return b, err
		}
		return nil, syscall.ENOENT
	})
}

// FormatLogEntry renders one log entry as key: value lines.
func FormatLogEntry(e store.LogEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "id:       %d\n", e.ID)
	fmt.Fprintf(&b, "at:       %s\n", e.At.UTC().Format(time.RFC3339Nano))
	fmt.Fprintf(&b, "op:       %s\n", e.Op)
	fmt.Fprintf(&b, "path:     %s\n", e.Path)
	if e.OldPath != "" {
		fmt.Fprintf(&b, "old_path: %s\n", e.OldPath)
	}
	fmt.Fprintf(&b, "db_user:  %s\n", e.DBUser)
	if e.AppUser != "" {
		fmt.Fprintf(&b, "user:     %s\n", e.AppUser)
	}
	fmt.Fprintf(&b, "node:     %d\n", e.NodeID)
	if e.UndoOf != 0 {
		fmt.Fprintf(&b, "undo_of:  %d\n", e.UndoOf)
	}
	return b.String()
}

// ---------- .savepoints ----------

type savepointFS struct{ f *FS }

func (sp *savepointFS) stat(ctx context.Context, rel []string) (Attr, error) {
	full := "/" + SavepointsDir + "/" + join(rel)
	switch len(rel) {
	case 0:
		return sp.f.dirAttr(full, 0o755), nil
	case 1:
		s, err := sp.f.S.GetSavepoint(ctx, rel[0])
		if err != nil {
			return Attr{}, err
		}
		a := sp.f.dirAttr(full, 0o755)
		a.Mtime, a.Ctime = s.At, s.At
		return a, nil
	case 2:
		data, err := sp.readFile(ctx, rel)
		if err != nil {
			return Attr{}, err
		}
		return sp.f.fileAttr(full, 0o444, len(data), time.Time{}), nil
	}
	return Attr{}, syscall.ENOENT
}

func (sp *savepointFS) readDir(ctx context.Context, rel []string) ([]Entry, error) {
	switch len(rel) {
	case 0:
		list, err := sp.f.S.Savepoints(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]Entry, len(list))
		for i, s := range list {
			out[i] = Entry{Name: s.Name, Kind: Dir, Ino: virtualIno("/" + SavepointsDir + "/" + s.Name)}
		}
		return out, nil
	case 1:
		if _, err := sp.f.S.GetSavepoint(ctx, rel[0]); err != nil {
			return nil, err
		}
		return []Entry{{Name: "info", Kind: File, Ino: virtualIno("/" + SavepointsDir + "/" + rel[0] + "/info")}}, nil
	}
	return nil, syscall.ENOTDIR
}

func (sp *savepointFS) readFile(ctx context.Context, rel []string) ([]byte, error) {
	if len(rel) != 2 {
		return nil, syscall.EISDIR
	}
	if rel[1] != "info" {
		return nil, syscall.ENOENT
	}
	s, err := sp.f.S.GetSavepoint(ctx, rel[0])
	if err != nil {
		return nil, err
	}
	return []byte(fmt.Sprintf("name:    %s\nlog_id:  %d\nat:      %s\nby:      %s\nauto:    %v\n",
		s.Name, s.LogID, s.At.UTC().Format(time.RFC3339), s.CreatedBy, s.Auto)), nil
}

func (sp *savepointFS) mkdir(ctx context.Context, rel []string) error {
	if len(rel) != 1 {
		return syscall.EPERM
	}
	_, err := sp.f.S.CreateSavepoint(ctx, rel[0])
	return err
}

func (sp *savepointFS) rmdir(ctx context.Context, rel []string) error {
	if len(rel) != 1 {
		return syscall.EPERM
	}
	return sp.f.S.DeleteSavepoint(ctx, rel[0])
}

// ---------- .undo ----------

type undoFS struct{ f *FS }

func (u *undoFS) stat(ctx context.Context, rel []string) (Attr, error) {
	full := "/" + UndoDir + "/" + join(rel)
	switch len(rel) {
	case 0:
		return u.f.dirAttr(full, 0o755), nil
	case 1:
		data, err := u.readFile(ctx, rel)
		if err != nil {
			return Attr{}, err
		}
		return u.f.fileAttr(full, 0o644, len(data), time.Time{}), nil
	}
	return Attr{}, syscall.ENOENT
}

func (u *undoFS) readDir(ctx context.Context, rel []string) ([]Entry, error) {
	if len(rel) != 0 {
		return nil, syscall.ENOTDIR
	}
	list, err := u.f.S.Savepoints(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, len(list))
	for i, s := range list {
		out[i] = Entry{Name: s.Name, Kind: File, Ino: virtualIno("/" + UndoDir + "/" + s.Name)}
	}
	return out, nil
}

func (u *undoFS) readFile(ctx context.Context, rel []string) ([]byte, error) {
	if len(rel) != 1 {
		return nil, syscall.EISDIR
	}
	return u.f.cachedRead("/"+UndoDir+"/"+rel[0], func() ([]byte, error) {
		target, err := u.f.S.ResolveUndoTarget(ctx, rel[0])
		if err != nil {
			return nil, err
		}
		ops, err := u.f.S.UndoPreview(ctx, target)
		if err != nil {
			return nil, err
		}
		return []byte(FormatUndoPreview(rel[0], target, ops)), nil
	})
}

// FormatUndoPreview renders the list of operations an undo would revert.
func FormatUndoPreview(name string, target int64, ops []store.LogEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# undo to %s (log id %d) reverts %d operation(s), newest first:\n", name, target, len(ops))
	for _, e := range ops {
		extra := ""
		if e.OldPath != "" {
			extra = " (from " + e.OldPath + ")"
		}
		fmt.Fprintf(&b, "%8d  %s  %-7s %s%s\n", e.ID, e.At.UTC().Format("2006-01-02 15:04:05"), e.Op, e.Path, extra)
	}
	b.WriteString("# write the word 'apply' to this file to perform the undo\n")
	return b.String()
}

func (u *undoFS) canCreate(ctx context.Context, rel []string) error {
	if len(rel) != 1 {
		return syscall.EPERM
	}
	_, err := u.f.S.ResolveUndoTarget(ctx, rel[0])
	return err
}

func (u *undoFS) writeFile(ctx context.Context, rel []string, data []byte) error {
	if len(rel) != 1 {
		return syscall.EPERM
	}
	cmd := strings.TrimSpace(string(data))
	if cmd == "" {
		return nil // truncate on open; the real content comes with the next flush
	}
	if cmd != "apply" {
		return syscall.EINVAL
	}
	target, err := u.f.S.ResolveUndoTarget(ctx, rel[0])
	if err != nil {
		return err
	}
	_, err = u.f.S.Undo(ctx, target)
	return err
}
