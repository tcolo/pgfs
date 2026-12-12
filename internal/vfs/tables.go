package vfs

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tcolo/pgfs/internal/store"
)

// ---------- .tables (data-first) ----------
//
//	.tables/<schema>/<table>/                       pipeline root
//	    <key>.json                                  one row (read/write/rm)
//	    .by/<col>/<value>/                          WHERE col = value
//	    .filter/<col>/<op>/<value>/                 WHERE col <op> value (eq ne lt le gt ge like ilike)
//	    .order/<col>/  .order/-<col>/               ORDER BY
//	    .first/<n>/  .last/<n>/                     LIMIT
//	    .columns/<a,b,c>/                           projection
//	    .export.json .export.csv .export.tsv        whole result
//	    .import.json .import.csv .import.tsv        write to upsert rows
//	    .info .count
//
// Segments chain, e.g. .by/status/open/.order/-created/.first/10/.export.csv,
// and the whole chain becomes one SQL statement.

type tablesFS struct{ f *FS }

// RowListLimit caps how many row files a directory listing shows.
const RowListLimit = 10000

type tnode int

const (
	tPipeline tnode = iota
	tByCols
	tByVals
	tFilterCols
	tFilterOps
	tFilterVals
	tOrderCols
	tLimit
	tColumns
	tRow
	tExport
	tImport
	tInfo
	tCount
)

type tpath struct {
	info *store.TableInfo
	q    store.Query
	kind tnode
	arg  string // column for tByVals/tFilterOps, key for tRow, format for export/import
}

var pipelineDirs = []string{".by", ".filter", ".order", ".first", ".last", ".columns"}
var exportFormats = []string{"json", "csv", "tsv"}

// EncodeKey turns a primary-key value into a safe file name stem.
func EncodeKey(k string) string {
	k = strings.ReplaceAll(k, "%", "%25")
	k = strings.ReplaceAll(k, "/", "%2F")
	if strings.HasPrefix(k, ".") {
		k = "%2E" + k[1:]
	}
	return k
}

// DecodeKey reverses EncodeKey.
func DecodeKey(name string) (string, bool) {
	k, err := url.PathUnescape(name)
	return k, err == nil
}

func (t *tablesFS) parse(ctx context.Context, rel []string) (*tpath, error) {
	info, err := t.f.S.Table(ctx, rel[0], rel[1])
	if err != nil {
		return nil, err
	}
	tp := &tpath{info: info, kind: tPipeline}
	segs := rel[2:]
	for i := 0; i < len(segs); i++ {
		seg := segs[i]
		left := len(segs) - i - 1 // segments after this one
		switch seg {
		case ".by":
			switch left {
			case 0:
				tp.kind = tByCols
				return tp, nil
			case 1:
				tp.kind, tp.arg = tByVals, segs[i+1]
				return tp, t.checkCol(info, segs[i+1])
			}
			if err := t.checkCol(info, segs[i+1]); err != nil {
				return nil, err
			}
			tp.q.Filters = append(tp.q.Filters, store.Filter{Col: segs[i+1], Op: "eq", Val: segs[i+2]})
			i += 2
		case ".filter":
			switch left {
			case 0:
				tp.kind = tFilterCols
				return tp, nil
			case 1:
				tp.kind, tp.arg = tFilterOps, segs[i+1]
				return tp, t.checkCol(info, segs[i+1])
			case 2:
				if !store.ValidOp(segs[i+2]) {
					return nil, syscall.ENOENT
				}
				tp.kind = tFilterVals
				return tp, t.checkCol(info, segs[i+1])
			}
			if err := t.checkCol(info, segs[i+1]); err != nil {
				return nil, err
			}
			if !store.ValidOp(segs[i+2]) {
				return nil, syscall.ENOENT
			}
			tp.q.Filters = append(tp.q.Filters, store.Filter{Col: segs[i+1], Op: segs[i+2], Val: segs[i+3]})
			i += 3
		case ".order":
			if left == 0 {
				tp.kind = tOrderCols
				return tp, nil
			}
			col, desc := segs[i+1], false
			if strings.HasPrefix(col, "-") {
				col, desc = col[1:], true
			}
			if err := t.checkCol(info, col); err != nil {
				return nil, err
			}
			tp.q.Orders = append(tp.q.Orders, store.Order{Col: col, Desc: desc})
			i++
		case ".first", ".last":
			if left == 0 {
				tp.kind = tLimit
				return tp, nil
			}
			n, err := strconv.Atoi(segs[i+1])
			if err != nil || n <= 0 {
				return nil, syscall.ENOENT
			}
			if tp.q.Limit > 0 && tp.q.Last != (seg == ".last") {
				return nil, syscall.ENOENT // mixing .first and .last is ambiguous
			}
			if tp.q.Limit == 0 || n < tp.q.Limit {
				tp.q.Limit = n
			}
			tp.q.Last = seg == ".last"
			i++
		case ".columns":
			if left == 0 {
				tp.kind = tColumns
				return tp, nil
			}
			cols := strings.Split(segs[i+1], ",")
			for _, c := range cols {
				if err := t.checkCol(info, c); err != nil {
					return nil, err
				}
			}
			tp.q.Columns = cols
			i++
		default:
			if left != 0 {
				return nil, syscall.ENOENT
			}
			switch {
			case seg == ".info":
				tp.kind = tInfo
			case seg == ".count":
				tp.kind = tCount
			case strings.HasPrefix(seg, ".export."):
				tp.kind, tp.arg = tExport, strings.TrimPrefix(seg, ".export.")
				if !validFormat(tp.arg) {
					return nil, syscall.ENOENT
				}
			case strings.HasPrefix(seg, ".import."):
				tp.kind, tp.arg = tImport, strings.TrimPrefix(seg, ".import.")
				if !validFormat(tp.arg) || !info.Writable {
					return nil, syscall.ENOENT
				}
			case strings.HasSuffix(seg, ".json") && info.PK != "" && len(seg) > len(".json"):
				key, ok := DecodeKey(strings.TrimSuffix(seg, ".json"))
				if !ok {
					return nil, syscall.ENOENT
				}
				tp.kind, tp.arg = tRow, key
			default:
				return nil, syscall.ENOENT
			}
		}
	}
	return tp, nil
}

func validFormat(f string) bool {
	for _, x := range exportFormats {
		if x == f {
			return true
		}
	}
	return false
}

func (t *tablesFS) checkCol(info *store.TableInfo, col string) error {
	for _, c := range info.Columns {
		if c.Name == col {
			return nil
		}
	}
	return syscall.ENOENT
}

func (tp *tpath) isDir() bool { return tp.kind < tRow }

func (t *tablesFS) stat(ctx context.Context, rel []string) (Attr, error) {
	full := "/" + TablesDir + "/" + join(rel)
	switch len(rel) {
	case 0:
		return t.f.dirAttr(full, 0o555), nil
	case 1:
		tables, err := t.f.S.Tables(ctx, rel[0])
		if err != nil {
			return Attr{}, err
		}
		if len(tables) == 0 {
			return Attr{}, syscall.ENOENT
		}
		return t.f.dirAttr(full, 0o555), nil
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		return Attr{}, err
	}
	if tp.isDir() {
		mode := uint32(0o555)
		if tp.info.Writable {
			mode = 0o755
		}
		return t.f.dirAttr(full, mode), nil
	}
	if tp.kind == tImport {
		return t.f.fileAttr(full, 0o644, 0, time.Time{}), nil
	}
	data, err := t.readFile(ctx, rel)
	if err != nil {
		return Attr{}, err
	}
	mode := uint32(0o444)
	if tp.kind == tRow && tp.info.Writable {
		mode = 0o644
	}
	return t.f.fileAttr(full, mode, len(data), time.Time{}), nil
}

func (t *tablesFS) readDir(ctx context.Context, rel []string) ([]Entry, error) {
	base := "/" + TablesDir + "/" + join(rel)
	if len(rel) > 0 {
		base += "/"
	} else {
		base = "/" + TablesDir + "/"
	}
	dirs := func(names ...string) []Entry {
		out := make([]Entry, 0, len(names))
		for _, n := range names {
			out = append(out, Entry{Name: n, Kind: Dir, Ino: virtualIno(base + n)})
		}
		return out
	}
	files := func(names ...string) []Entry {
		out := make([]Entry, 0, len(names))
		for _, n := range names {
			out = append(out, Entry{Name: n, Kind: File, Ino: virtualIno(base + n)})
		}
		return out
	}
	switch len(rel) {
	case 0:
		schemas, err := t.f.S.Schemas(ctx)
		if err != nil {
			return nil, err
		}
		return dirs(schemas...), nil
	case 1:
		tables, err := t.f.S.Tables(ctx, rel[0])
		if err != nil {
			return nil, err
		}
		if len(tables) == 0 {
			return nil, syscall.ENOENT
		}
		return dirs(tables...), nil
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		return nil, err
	}
	colNames := func() []string {
		out := make([]string, len(tp.info.Columns))
		for i, c := range tp.info.Columns {
			out[i] = c.Name
		}
		return out
	}
	switch tp.kind {
	case tPipeline:
		out := dirs(pipelineDirs...)
		out = append(out, files(".info", ".count")...)
		for _, f := range exportFormats {
			out = append(out, files(".export."+f)...)
		}
		if tp.info.Writable {
			for _, f := range exportFormats {
				out = append(out, files(".import."+f)...)
			}
		}
		keys, err := t.f.S.RowKeys(ctx, tp.info, tp.q, RowListLimit)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			out = append(out, files(EncodeKey(k)+".json")...)
		}
		return out, nil
	case tByCols, tFilterCols, tOrderCols:
		names := colNames()
		if tp.kind == tOrderCols {
			for _, n := range colNames() {
				names = append(names, "-"+n)
			}
		}
		return dirs(names...), nil
	case tByVals:
		vals, err := t.f.S.DistinctValues(ctx, tp.info, tp.q, tp.arg, 1000)
		if err != nil {
			return nil, err
		}
		var safe []string
		for _, v := range vals {
			if v != "" && !strings.Contains(v, "/") && v != "." && v != ".." {
				safe = append(safe, v)
			}
		}
		return dirs(safe...), nil
	case tFilterOps:
		return dirs(store.FilterOps()...), nil
	case tColumns:
		return dirs(strings.Join(colNames(), ",")), nil
	case tFilterVals, tLimit:
		return nil, nil // any value works; nothing to enumerate
	}
	return nil, syscall.ENOTDIR
}

func (t *tablesFS) readFile(ctx context.Context, rel []string) ([]byte, error) {
	if len(rel) < 3 {
		return nil, syscall.EISDIR
	}
	key := "/" + TablesDir + "/" + join(rel)
	return t.f.cachedRead(key, func() ([]byte, error) {
		tp, err := t.parse(ctx, rel)
		if err != nil {
			return nil, err
		}
		switch tp.kind {
		case tRow:
			return t.f.S.Row(ctx, tp.info, tp.q, tp.arg)
		case tExport:
			switch tp.arg {
			case "json":
				return t.f.S.ExportJSON(ctx, tp.info, tp.q)
			case "csv":
				return t.f.S.ExportDelimited(ctx, tp.info, tp.q, ',')
			default:
				return t.f.S.ExportDelimited(ctx, tp.info, tp.q, '\t')
			}
		case tImport:
			return []byte{}, nil
		case tCount:
			n, err := t.f.S.Count(ctx, tp.info, tp.q)
			if err != nil {
				return nil, err
			}
			return []byte(fmt.Sprintf("%d\n", n)), nil
		case tInfo:
			n, err := t.f.S.Count(ctx, tp.info, store.Query{})
			if err != nil {
				return nil, err
			}
			return tp.info.Describe(n), nil
		}
		return nil, syscall.EISDIR
	})
}

func (t *tablesFS) canCreate(ctx context.Context, rel []string) error {
	if len(rel) < 3 {
		return syscall.EPERM
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		if err == syscall.ENOENT {
			return syscall.EPERM
		}
		return err
	}
	if (tp.kind == tRow || tp.kind == tImport) && tp.info.Writable {
		return nil
	}
	return syscall.EROFS
}

func (t *tablesFS) writeFile(ctx context.Context, rel []string, data []byte) error {
	if len(rel) < 3 {
		return syscall.EPERM
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil // open(O_TRUNC) before the real write
	}
	switch tp.kind {
	case tRow:
		return t.f.S.UpsertRow(ctx, tp.info, tp.arg, data)
	case tImport:
		switch tp.arg {
		case "json":
			_, err = t.f.S.ImportJSON(ctx, tp.info, data)
		case "csv":
			_, err = t.f.S.ImportDelimited(ctx, tp.info, data, ',')
		default:
			_, err = t.f.S.ImportDelimited(ctx, tp.info, data, '\t')
		}
		return err
	}
	return syscall.EROFS
}

func (t *tablesFS) remove(ctx context.Context, rel []string) error {
	if len(rel) < 3 {
		return syscall.EPERM
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		return err
	}
	if tp.kind != tRow {
		return syscall.EPERM
	}
	return t.f.S.DeleteRow(ctx, tp.info, tp.arg)
}

// readDirAttrs lists a pipeline directory with exact row-file sizes using a
// single query instead of one query per row.
func (t *tablesFS) readDirAttrs(ctx context.Context, rel []string) ([]EntryAttr, bool, error) {
	if len(rel) < 2 {
		return nil, false, nil
	}
	tp, err := t.parse(ctx, rel)
	if err != nil {
		return nil, true, err
	}
	if tp.kind != tPipeline {
		return nil, false, nil
	}
	ents, err := t.readDir(ctx, rel)
	if err != nil {
		return nil, true, err
	}
	sizes, err := t.f.S.RowSizes(ctx, tp.info, tp.q, RowListLimit)
	if err != nil {
		return nil, true, err
	}
	base := "/" + TablesDir + "/" + join(rel)
	mode := uint32(0o444)
	if tp.info.Writable {
		mode = 0o644
	}
	out := make([]EntryAttr, 0, len(ents))
	for _, e := range ents {
		full := base + "/" + e.Name
		if e.Kind == Dir {
			out = append(out, EntryAttr{Name: e.Name, Attr: t.f.dirAttr(full, 0o555)})
			continue
		}
		if !strings.HasPrefix(e.Name, ".") || strings.HasPrefix(e.Name, "%2E") {
			key, _ := DecodeKey(strings.TrimSuffix(e.Name, ".json"))
			if size, ok := sizes[key]; ok {
				out = append(out, EntryAttr{Name: e.Name, Attr: t.f.fileAttr(full, mode, size, time.Time{})})
				continue
			}
		}
		a, err := t.stat(ctx, append(append([]string{}, rel...), e.Name))
		if err == nil {
			out = append(out, EntryAttr{Name: e.Name, Attr: a})
		}
	}
	return out, true, nil
}
