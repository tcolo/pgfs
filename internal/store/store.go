// Package store holds all SQL for pgfs: the file tree, history, and
// data-first table access. It knows nothing about FUSE.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/lib/pq"
)

// Node kinds as stored in the kind column.
const (
	KindDir     = 'd'
	KindFile    = 'f'
	KindSymlink = 'l'
)

// RootID is the id of the root directory row.
const RootID = 1

// Node is a row of the node table without its content.
type Node struct {
	ID       int64
	ParentID int64
	Name     string
	Kind     byte
	Mode     uint32
	UID, GID uint32
	Size     int64
	Target   string
	Mtime    time.Time
	Ctime    time.Time
}

// Store is a handle on one pgfs filesystem (one schema in one database).
type Store struct {
	DB            *sql.DB
	Schema        string        // unquoted schema name
	User          string        // recorded as app_user in the oplog
	AutoSavepoint time.Duration // 0 disables automatic savepoints

	qs     string // quoted schema
	tables tableCache
}

// Open connects to PostgreSQL. It does not install the schema; call Install.
func Open(ctx context.Context, dsn, schema string) (*Store, error) {
	if schema == "" {
		schema = "pgfs"
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxIdleTime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connect: %w", scrub(err, dsn))
	}
	return &Store{DB: db, Schema: schema, qs: pq.QuoteIdentifier(schema)}, nil
}

// Close closes the connection pool.
func (s *Store) Close() error { return s.DB.Close() }

func (s *Store) q(query string) string { return strings.ReplaceAll(query, "{{S}}", s.qs) }

// Install creates or upgrades the pgfs objects. It is safe to run repeatedly
// and concurrently (guarded by an advisory lock).
func (s *Store) Install(ctx context.Context) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `select pg_advisory_xact_lock(hashtext('pgfs-install:' || $1))`, s.Schema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.q(ddl)); err != nil {
		return fmt.Errorf("install schema %s: %w", s.Schema, err)
	}
	return tx.Commit()
}

// Installed reports whether the node table exists.
func (s *Store) Installed(ctx context.Context) (bool, error) {
	var ok bool
	err := s.DB.QueryRowContext(ctx, `select to_regclass($1) is not null`, s.qs+".node").Scan(&ok)
	return ok, err
}

// SplitPath turns "/a/b/" into ["a","b"]. The root is an empty slice.
func SplitPath(p string) []string {
	var out []string
	for _, c := range strings.Split(p, "/") {
		if c != "" && c != "." {
			out = append(out, c)
		}
	}
	return out
}

func parentAndName(p string) ([]string, string, error) {
	c := SplitPath(p)
	if len(c) == 0 {
		return nil, "", syscall.EINVAL
	}
	return c[:len(c)-1], c[len(c)-1], nil
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

const nodeCols = `n.id, coalesce(n.parent_id, 0), n.name, n.kind, n.mode, n.uid, n.gid, n.size, coalesce(n.target, ''), n.mtime, n.ctime`

type scanner interface{ Scan(dest ...any) error }

func scanNode(r scanner) (Node, error) {
	var n Node
	var kind string
	err := r.Scan(&n.ID, &n.ParentID, &n.Name, &kind, &n.Mode, &n.UID, &n.GID, &n.Size, &n.Target, &n.Mtime, &n.Ctime)
	if len(kind) > 0 {
		n.Kind = kind[0]
	}
	return n, err
}

// resolve walks the path components in a single recursive query.
func (s *Store) resolve(ctx context.Context, q querier, comps []string, lock bool) (Node, error) {
	if comps == nil {
		comps = []string{} // a nil slice would be sent as NULL
	}
	query := s.q(`
with recursive w (id, depth) as (
    select 1::bigint, 0
    union all
    select n.id, w.depth + 1
    from w join {{S}}.node n on n.parent_id = w.id and n.name = ($1::text[])[w.depth + 1]
    where w.depth < cardinality($1::text[])
)
select ` + nodeCols + ` from w join {{S}}.node n on n.id = w.id
where w.depth = cardinality($1::text[])`)
	if lock {
		query += " for update of n"
	}
	n, err := scanNode(q.QueryRowContext(ctx, query, pq.Array(comps)))
	if errors.Is(err, sql.ErrNoRows) {
		return Node{}, syscall.ENOENT
	}
	return n, err
}

// Lookup returns the node at path p.
func (s *Store) Lookup(ctx context.Context, p string) (Node, error) {
	return s.resolve(ctx, s.DB, SplitPath(p), false)
}

// Children lists the entries of directory id.
func (s *Store) Children(ctx context.Context, id int64) ([]Node, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`select `+nodeCols+` from {{S}}.node n where n.parent_id = $1 order by n.name`), id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// Content returns the bytes of a file node.
func (s *Store) Content(ctx context.Context, id int64) ([]byte, error) {
	var b []byte
	err := s.DB.QueryRowContext(ctx, s.q(`select coalesce(content, ''::bytea) from {{S}}.node where id = $1`), id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, syscall.ENOENT
	}
	return b, err
}

// tx runs fn in a transaction tagged with the pgfs user, after an optional
// automatic savepoint check.
func (s *Store) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `select set_config('pgfs.user', $1, true)`, s.User); err != nil {
		return err
	}
	if s.AutoSavepoint > 0 {
		gap := fmt.Sprintf("%d milliseconds", s.AutoSavepoint.Milliseconds())
		if _, err := tx.ExecContext(ctx, s.q(`select {{S}}.autosave($1::interval)`), gap); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	return mapPQ(tx.Commit())
}

func mapPQ(err error) error {
	var pe *pq.Error
	if errors.As(err, &pe) {
		switch pe.Code {
		case "23505":
			return syscall.EEXIST
		case "23503":
			return syscall.ENOTEMPTY
		case "23514":
			return syscall.EINVAL
		}
	}
	return err
}

func (s *Store) parentDir(ctx context.Context, tx *sql.Tx, comps []string) (Node, error) {
	parent, err := s.resolve(ctx, tx, comps, false)
	if err != nil {
		return Node{}, err
	}
	if parent.Kind != KindDir {
		return Node{}, syscall.ENOTDIR
	}
	return parent, nil
}

// CreateSpec describes a new node.
type CreateSpec struct {
	Kind     byte
	Mode     uint32
	UID, GID uint32
	Content  []byte
	Target   string
}

// Create inserts a new node at p. It fails with EEXIST if p exists.
func (s *Store) Create(ctx context.Context, p string, spec CreateSpec) (Node, error) {
	dir, name, err := parentAndName(p)
	if err != nil {
		return Node{}, err
	}
	var out Node
	err = s.tx(ctx, func(tx *sql.Tx) error {
		parent, err := s.parentDir(ctx, tx, dir)
		if err != nil {
			return err
		}
		var content any
		if spec.Kind == KindFile {
			if spec.Content == nil {
				spec.Content = []byte{}
			}
			content = spec.Content
		}
		var target any
		if spec.Kind == KindSymlink {
			target = spec.Target
		}
		row := tx.QueryRowContext(ctx, s.q(`
insert into {{S}}.node as n (parent_id, name, kind, mode, uid, gid, content, target)
values ($1, $2, $3, $4, $5, $6, $7, $8)
returning `+nodeCols), parent.ID, name, string(spec.Kind), spec.Mode, spec.UID, spec.GID, content, target)
		out, err = scanNode(row)
		return mapPQ(err)
	})
	return out, err
}

// WriteFile atomically replaces the content of the file at p, creating it
// with mode if it does not exist.
func (s *Store) WriteFile(ctx context.Context, p string, data []byte, mode, uid, gid uint32) error {
	comps := SplitPath(p)
	if len(comps) == 0 {
		return syscall.EISDIR
	}
	if data == nil {
		data = []byte{}
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		n, err := s.resolve(ctx, tx, comps, true)
		switch {
		case err == nil:
			if n.Kind == KindDir {
				return syscall.EISDIR
			}
			if n.Kind != KindFile {
				return syscall.EINVAL
			}
			_, err = tx.ExecContext(ctx, s.q(`update {{S}}.node set content = $2, mtime = clock_timestamp(), ctime = clock_timestamp() where id = $1`), n.ID, data)
			return err
		case errors.Is(err, syscall.ENOENT):
			parent, err := s.parentDir(ctx, tx, comps[:len(comps)-1])
			if err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, s.q(`insert into {{S}}.node (parent_id, name, kind, mode, uid, gid, content) values ($1, $2, 'f', $3, $4, $5, $6)`),
				parent.ID, comps[len(comps)-1], mode, uid, gid, data)
			return mapPQ(err)
		default:
			return err
		}
	})
}

// WriteByID atomically replaces the content of file id. It is used by open
// file handles so that a rename while the file is open does not matter.
func (s *Store) WriteByID(ctx context.Context, id int64, data []byte) error {
	if data == nil {
		data = []byte{}
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set content = $2, mtime = clock_timestamp(), ctime = clock_timestamp() where id = $1 and kind = 'f'`), id, data)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return syscall.ENOENT
		}
		return nil
	})
}

// Remove deletes a file/symlink (dir=false) or an empty directory (dir=true).
func (s *Store) Remove(ctx context.Context, p string, dir bool) error {
	comps := SplitPath(p)
	if len(comps) == 0 {
		return syscall.EBUSY
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		n, err := s.resolve(ctx, tx, comps, true)
		if err != nil {
			return err
		}
		if dir && n.Kind != KindDir {
			return syscall.ENOTDIR
		}
		if !dir && n.Kind == KindDir {
			return syscall.EISDIR
		}
		if dir {
			var has bool
			if err := tx.QueryRowContext(ctx, s.q(`select exists (select 1 from {{S}}.node where parent_id = $1)`), n.ID).Scan(&has); err != nil {
				return err
			}
			if has {
				return syscall.ENOTEMPTY
			}
		}
		_, err = tx.ExecContext(ctx, s.q(`delete from {{S}}.node where id = $1`), n.ID)
		return mapPQ(err)
	})
}

// Rename moves oldp to newp with POSIX rename semantics. With noReplace it
// fails if newp exists.
func (s *Store) Rename(ctx context.Context, oldp, newp string, noReplace bool) error {
	oc, nc := SplitPath(oldp), SplitPath(newp)
	if len(oc) == 0 || len(nc) == 0 {
		return syscall.EBUSY
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		src, err := s.resolve(ctx, tx, oc, true)
		if err != nil {
			return err
		}
		parent, err := s.parentDir(ctx, tx, nc[:len(nc)-1])
		if err != nil {
			return err
		}
		if src.Kind == KindDir {
			// Refuse to move a directory into its own subtree.
			var inside bool
			err := tx.QueryRowContext(ctx, s.q(`
with recursive up (id, parent_id) as (
    select id, parent_id from {{S}}.node where id = $1
    union all
    select n.id, n.parent_id from {{S}}.node n join up on n.id = up.parent_id
)
select exists (select 1 from up where id = $2)`), parent.ID, src.ID).Scan(&inside)
			if err != nil {
				return err
			}
			if inside {
				return syscall.EINVAL
			}
		}
		dst, err := s.resolve(ctx, tx, nc, true)
		switch {
		case err == nil:
			if dst.ID == src.ID {
				return nil
			}
			if noReplace {
				return syscall.EEXIST
			}
			if dst.Kind == KindDir {
				if src.Kind != KindDir {
					return syscall.EISDIR
				}
				var has bool
				if err := tx.QueryRowContext(ctx, s.q(`select exists (select 1 from {{S}}.node where parent_id = $1)`), dst.ID).Scan(&has); err != nil {
					return err
				}
				if has {
					return syscall.ENOTEMPTY
				}
			} else if src.Kind == KindDir {
				return syscall.ENOTDIR
			}
			if _, err := tx.ExecContext(ctx, s.q(`delete from {{S}}.node where id = $1`), dst.ID); err != nil {
				return err
			}
		case errors.Is(err, syscall.ENOENT):
		default:
			return err
		}
		_, err = tx.ExecContext(ctx, s.q(`update {{S}}.node set parent_id = $2, name = $3, ctime = clock_timestamp() where id = $1`),
			src.ID, parent.ID, nc[len(nc)-1])
		return mapPQ(err)
	})
}

// SetAttr carries optional attribute changes.
type SetAttr struct {
	Mode     *uint32
	UID, GID *uint32
	Size     *int64
	Mtime    *time.Time
}

// SetAttr applies attribute changes to the node at p in one transaction.
func (s *Store) SetAttr(ctx context.Context, p string, a SetAttr) error {
	comps := SplitPath(p)
	return s.tx(ctx, func(tx *sql.Tx) error {
		n, err := s.resolve(ctx, tx, comps, true)
		if err != nil {
			return err
		}
		if a.Size != nil {
			if n.Kind == KindDir {
				return syscall.EISDIR
			}
			if n.Kind != KindFile || *a.Size < 0 {
				return syscall.EINVAL
			}
			var cur []byte
			if err := tx.QueryRowContext(ctx, s.q(`select coalesce(content, ''::bytea) from {{S}}.node where id = $1`), n.ID).Scan(&cur); err != nil {
				return err
			}
			if int64(len(cur)) != *a.Size {
				_, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set content = $2, mtime = clock_timestamp() where id = $1`), n.ID, Resize(cur, *a.Size))
				if err != nil {
					return err
				}
			}
		}
		if a.Mode != nil {
			if _, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set mode = $2, ctime = clock_timestamp() where id = $1`), n.ID, *a.Mode&0o7777); err != nil {
				return err
			}
		}
		if a.UID != nil {
			if _, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set uid = $2, ctime = clock_timestamp() where id = $1`), n.ID, *a.UID); err != nil {
				return err
			}
		}
		if a.GID != nil {
			if _, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set gid = $2, ctime = clock_timestamp() where id = $1`), n.ID, *a.GID); err != nil {
				return err
			}
		}
		if a.Mtime != nil {
			if _, err := tx.ExecContext(ctx, s.q(`update {{S}}.node set mtime = $2 where id = $1`), n.ID, *a.Mtime); err != nil {
				return err
			}
		}
		return nil
	})
}

// Resize truncates or zero-extends b to size bytes.
func Resize(b []byte, size int64) []byte {
	if int64(len(b)) >= size {
		return b[:size]
	}
	out := make([]byte, size)
	copy(out, b)
	return out
}

// scrub removes the password from error text.
func scrub(err error, dsn string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	for _, field := range strings.Fields(dsn) {
		if strings.HasPrefix(field, "password=") {
			msg = strings.ReplaceAll(msg, strings.TrimPrefix(field, "password="), "****")
		}
	}
	if i := strings.Index(dsn, "://"); i >= 0 {
		rest := dsn[i+3:]
		if at := strings.Index(rest, "@"); at >= 0 {
			if colon := strings.Index(rest[:at], ":"); colon >= 0 {
				msg = strings.ReplaceAll(msg, rest[colon+1:at], "****")
			}
		}
	}
	return errors.New(msg)
}
