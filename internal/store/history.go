package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Version is one stored snapshot of a node (its state before a change).
type Version struct {
	VID     int64
	NodeID  int64
	Path    string
	Kind    byte
	Mode    uint32
	Size    int64
	Mtime   time.Time
	SavedAt time.Time
}

// Versions returns the snapshots relevant to path p: those of the node that
// lives at p now, plus those of any node that used to live at p.
func (s *Store) Versions(ctx context.Context, p string) ([]Version, error) {
	p = "/" + strings.Join(SplitPath(p), "/")
	var curID int64
	if n, err := s.Lookup(ctx, p); err == nil {
		curID = n.ID
	} else if !errors.Is(err, syscall.ENOENT) {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, s.q(`
select v.vid, v.node_id, v.path, v.kind, v.mode, coalesce(octet_length(v.content), octet_length(v.target), 0), v.mtime, v.saved_at
from {{S}}.node_version v
where v.kind <> 'd'
  and (v.node_id = $1 or v.node_id in (select node_id from {{S}}.node_version where path = $2))
order by v.vid`), curID, p)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Version
	for rows.Next() {
		var v Version
		var kind string
		if err := rows.Scan(&v.VID, &v.NodeID, &v.Path, &kind, &v.Mode, &v.Size, &v.Mtime, &v.SavedAt); err != nil {
			return nil, err
		}
		v.Kind = kind[0]
		out = append(out, v)
	}
	return out, rows.Err()
}

// VersionContent returns the bytes (or symlink target) of a snapshot.
func (s *Store) VersionContent(ctx context.Context, vid int64) ([]byte, error) {
	var b []byte
	err := s.DB.QueryRowContext(ctx, s.q(`select coalesce(content, convert_to(target, 'UTF8'), ''::bytea) from {{S}}.node_version where vid = $1`), vid).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, syscall.ENOENT
	}
	return b, err
}

// HistoryPathInfo says whether p has file history and/or is a directory in
// the history namespace (currently, or as a prefix of some historical path).
func (s *Store) HistoryPathInfo(ctx context.Context, p string) (hasVersions, isDir bool, err error) {
	comps := SplitPath(p)
	if len(comps) == 0 {
		return false, true, nil
	}
	p = "/" + strings.Join(comps, "/")
	if n, err := s.Lookup(ctx, p); err == nil {
		if n.Kind == KindDir {
			return false, true, nil
		}
		hasVersions = true
	} else if !errors.Is(err, syscall.ENOENT) {
		return false, false, err
	}
	var past bool
	err = s.DB.QueryRowContext(ctx, s.q(`
select exists (select 1 from {{S}}.node_version where path = $1 and kind <> 'd'),
       exists (select 1 from {{S}}.node_version where path like $2 escape '\')`),
		p, likeEscape(p)+"/%").Scan(&past, &isDir)
	if err != nil {
		return false, false, err
	}
	return hasVersions || past, isDir, nil
}

func likeEscape(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

// HistoryChildren lists names below directory p in the history namespace:
// current children plus every name that ever existed directly below p.
func (s *Store) HistoryChildren(ctx context.Context, p string) ([]string, error) {
	comps := SplitPath(p)
	prefix := "/" + strings.Join(comps, "/")
	if prefix != "/" {
		prefix += "/"
	}
	set := map[string]bool{}
	if n, err := s.Lookup(ctx, prefix); err == nil && n.Kind == KindDir {
		kids, err := s.Children(ctx, n.ID)
		if err != nil {
			return nil, err
		}
		for _, k := range kids {
			set[k.Name] = true
		}
	}
	rows, err := s.DB.QueryContext(ctx, s.q(`
select distinct split_part(substr(path, $2), '/', 1)
from {{S}}.node_version where path like $1 escape '\'`), likeEscape(prefix)+"%", len(prefix)+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if name != "" {
			set[name] = true
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, rows.Err()
}

// LogEntry is one row of the operation log.
type LogEntry struct {
	ID        int64
	At        time.Time
	DBUser    string
	AppUser   string
	Op        string
	NodeID    int64
	Path      string
	OldPath   string
	VIDBefore int64
	UndoOf    int64
}

const logCols = `id, at, db_user, coalesce(app_user, ''), op, node_id, path, coalesce(old_path, ''), coalesce(vid_before, 0), coalesce(undo_of, 0)`

func scanLog(r scanner) (LogEntry, error) {
	var e LogEntry
	err := r.Scan(&e.ID, &e.At, &e.DBUser, &e.AppUser, &e.Op, &e.NodeID, &e.Path, &e.OldPath, &e.VIDBefore, &e.UndoOf)
	return e, err
}

func (s *Store) logQuery(ctx context.Context, where string, args ...any) ([]LogEntry, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`select `+logCols+` from {{S}}.oplog `+where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LogEntry
	for rows.Next() {
		e, err := scanLog(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Log returns the most recent limit entries, oldest first.
func (s *Store) Log(ctx context.Context, limit int) ([]LogEntry, error) {
	out, err := s.logQuery(ctx, `order by id desc limit $1`, limit)
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, err
}

// LogEntryByID fetches one oplog entry.
func (s *Store) LogEntryByID(ctx context.Context, id int64) (LogEntry, error) {
	out, err := s.logQuery(ctx, `where id = $1`, id)
	if err != nil {
		return LogEntry{}, err
	}
	if len(out) == 0 {
		return LogEntry{}, syscall.ENOENT
	}
	return out[0], nil
}

// LogBefore returns the content before the operation (nil if none).
func (s *Store) LogBefore(ctx context.Context, e LogEntry) ([]byte, error) {
	if e.VIDBefore == 0 {
		return nil, nil
	}
	return s.VersionContent(ctx, e.VIDBefore)
}

// LogAfter returns the content right after the operation: the snapshot
// taken by the next change to the same node, or its current content.
func (s *Store) LogAfter(ctx context.Context, e LogEntry) ([]byte, error) {
	if e.Op == "delete" {
		return nil, nil
	}
	var vid int64
	var op string
	err := s.DB.QueryRowContext(ctx, s.q(`
select coalesce(vid_before, 0), op from {{S}}.oplog
where node_id = $1 and id > $2 order by id limit 1`), e.NodeID, e.ID).Scan(&vid, &op)
	switch {
	case err == nil && vid != 0:
		return s.VersionContent(ctx, vid)
	case err == nil:
		return nil, nil
	case errors.Is(err, sql.ErrNoRows):
		var b []byte
		err := s.DB.QueryRowContext(ctx, s.q(`select coalesce(content, convert_to(target, 'UTF8'), ''::bytea) from {{S}}.node where id = $1`), e.NodeID).Scan(&b)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return b, err
	default:
		return nil, err
	}
}

// Savepoint is a named bookmark into the oplog.
type Savepoint struct {
	Name      string
	LogID     int64
	At        time.Time
	CreatedBy string
	Auto      bool
}

// Savepoints lists all savepoints, oldest first.
func (s *Store) Savepoints(ctx context.Context) ([]Savepoint, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`select name, log_id, at, created_by, auto from {{S}}.savepoint order by log_id, at`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Savepoint
	for rows.Next() {
		var sp Savepoint
		if err := rows.Scan(&sp.Name, &sp.LogID, &sp.At, &sp.CreatedBy, &sp.Auto); err != nil {
			return nil, err
		}
		out = append(out, sp)
	}
	return out, rows.Err()
}

// GetSavepoint fetches one savepoint by name.
func (s *Store) GetSavepoint(ctx context.Context, name string) (Savepoint, error) {
	var sp Savepoint
	err := s.DB.QueryRowContext(ctx, s.q(`select name, log_id, at, created_by, auto from {{S}}.savepoint where name = $1`), name).
		Scan(&sp.Name, &sp.LogID, &sp.At, &sp.CreatedBy, &sp.Auto)
	if errors.Is(err, sql.ErrNoRows) {
		return sp, syscall.ENOENT
	}
	return sp, err
}

// CreateSavepoint bookmarks the current end of the oplog.
func (s *Store) CreateSavepoint(ctx context.Context, name string) (Savepoint, error) {
	if name == "" || strings.ContainsAny(name, "/\x00") {
		return Savepoint{}, syscall.EINVAL
	}
	var sp Savepoint
	err := s.DB.QueryRowContext(ctx, s.q(`
insert into {{S}}.savepoint (name, log_id, created_by)
values ($1, (select coalesce(max(id), 0) from {{S}}.oplog), coalesce(nullif($2, ''), current_user))
returning name, log_id, at, created_by, auto`), name, s.User).Scan(&sp.Name, &sp.LogID, &sp.At, &sp.CreatedBy, &sp.Auto)
	return sp, mapPQ(err)
}

// DeleteSavepoint removes a savepoint (the history itself is kept).
func (s *Store) DeleteSavepoint(ctx context.Context, name string) error {
	res, err := s.DB.ExecContext(ctx, s.q(`delete from {{S}}.savepoint where name = $1`), name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return syscall.ENOENT
	}
	return nil
}

// ResolveUndoTarget maps a savepoint name, "log-<id>" or "<id>" to an oplog id.
func (s *Store) ResolveUndoTarget(ctx context.Context, target string) (int64, error) {
	if sp, err := s.GetSavepoint(ctx, target); err == nil {
		return sp.LogID, nil
	} else if !errors.Is(err, syscall.ENOENT) {
		return 0, err
	}
	idText := strings.TrimPrefix(target, "log-")
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id < 0 {
		return 0, syscall.ENOENT
	}
	if id == 0 {
		return 0, nil
	}
	if _, err := s.LogEntryByID(ctx, id); err != nil {
		return 0, err
	}
	return id, nil
}

// UndoPreview lists the operations that Undo(target) would revert, newest first.
func (s *Store) UndoPreview(ctx context.Context, target int64) ([]LogEntry, error) {
	return s.logQuery(ctx, `where id > $1 order by id desc`, target)
}

// Undo reverts all operations after target and returns how many were reverted.
func (s *Store) Undo(ctx context.Context, target int64) (int, error) {
	var n int
	err := s.tx(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, s.q(`select {{S}}.undo_to($1)`), target).Scan(&n)
	})
	return n, err
}

// Prune deletes history older than before. Savepoints and log entries that
// point into the pruned range are removed as well.
func (s *Store) Prune(ctx context.Context, before time.Time) (logs, versions int64, err error) {
	err = s.tx(ctx, func(tx *sql.Tx) error {
		var maxID int64
		if err := tx.QueryRowContext(ctx, s.q(`select coalesce(max(id), 0) from {{S}}.oplog where at < $1`), before).Scan(&maxID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.q(`delete from {{S}}.savepoint where log_id <= $1`), maxID); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.q(`delete from {{S}}.oplog where id <= $1`), maxID)
		if err != nil {
			return err
		}
		logs, _ = res.RowsAffected()
		res, err = tx.ExecContext(ctx, s.q(`
delete from {{S}}.node_version v where v.saved_at < $1
and not exists (select 1 from {{S}}.oplog o where o.vid_before = v.vid)`), before)
		if err != nil {
			return err
		}
		versions, _ = res.RowsAffected()
		return nil
	})
	return
}
