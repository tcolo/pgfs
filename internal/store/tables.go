package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lib/pq"
)

// Column describes one table column.
type Column struct {
	Name string
	Type string // format_type() output, used for casts
}

// TableInfo describes a table or view exposed under .tables.
type TableInfo struct {
	Schema, Table string
	Kind          string // r, p, v, m, f
	Columns       []Column
	PK            string // single-column primary key, "" if none
	Writable      bool
}

func (t *TableInfo) col(name string) (Column, bool) {
	for _, c := range t.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return Column{}, false
}

func (t *TableInfo) fqn() string {
	return pq.QuoteIdentifier(t.Schema) + "." + pq.QuoteIdentifier(t.Table)
}

type tableCache struct {
	mu sync.Mutex
	m  map[string]cachedInfo
}

type cachedInfo struct {
	info *TableInfo
	at   time.Time
}

const tableCacheTTL = 5 * time.Second

// Schemas lists schemas that contain at least one readable table or view.
func (s *Store) Schemas(ctx context.Context) ([]string, error) {
	return s.strings(ctx, `
select distinct n.nspname from pg_class c join pg_namespace n on n.oid = c.relnamespace
where c.relkind in ('r','p','v','m','f')
  and n.nspname not in ('pg_catalog', 'information_schema', $1)
  and n.nspname not like 'pg\_%'
  and has_schema_privilege(n.oid, 'usage')
  and has_table_privilege(c.oid, 'select')
order by 1`, s.Schema)
}

// Tables lists readable tables and views in schema.
func (s *Store) Tables(ctx context.Context, schema string) ([]string, error) {
	if schema == s.Schema {
		return nil, syscall.ENOENT
	}
	return s.strings(ctx, `
select c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname = $1 and c.relkind in ('r','p','v','m','f')
  and not c.relispartition
  and has_table_privilege(c.oid, 'select')
order by 1`, schema)
}

func (s *Store) strings(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Table returns cached metadata for schema.table.
func (s *Store) Table(ctx context.Context, schema, table string) (*TableInfo, error) {
	if schema == s.Schema {
		return nil, syscall.ENOENT
	}
	key := schema + "\x00" + table
	s.tables.mu.Lock()
	if c, ok := s.tables.m[key]; ok && time.Since(c.at) < tableCacheTTL {
		s.tables.mu.Unlock()
		return c.info, nil
	}
	s.tables.mu.Unlock()

	t := &TableInfo{Schema: schema, Table: table}
	var oid uint32
	err := s.DB.QueryRowContext(ctx, `
select c.oid, c.relkind, has_table_privilege(c.oid, 'insert') and has_table_privilege(c.oid, 'update') and c.relkind in ('r','p')
from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname = $1 and c.relname = $2 and c.relkind in ('r','p','v','m','f')
  and has_table_privilege(c.oid, 'select')`, schema, table).Scan(&oid, &t.Kind, &t.Writable)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, syscall.ENOENT
	}
	if err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `
select a.attname, format_type(a.atttypid, a.atttypmod) from pg_attribute a
where a.attrelid = $1 and a.attnum > 0 and not a.attisdropped order by a.attnum`, oid)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var c Column
		if err := rows.Scan(&c.Name, &c.Type); err != nil {
			rows.Close()
			return nil, err
		}
		t.Columns = append(t.Columns, c)
	}
	rows.Close()
	var pk sql.NullString
	err = s.DB.QueryRowContext(ctx, `
select a.attname from pg_index i join pg_attribute a on a.attrelid = i.indrelid and a.attnum = i.indkey[0]
where i.indrelid = $1 and i.indisprimary and i.indnkeyatts = 1`, oid).Scan(&pk)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	t.PK = pk.String
	if t.PK == "" {
		t.Writable = false
	}
	s.tables.mu.Lock()
	if s.tables.m == nil {
		s.tables.m = map[string]cachedInfo{}
	}
	s.tables.m[key] = cachedInfo{t, time.Now()}
	s.tables.mu.Unlock()
	return t, nil
}

// Filter is one WHERE condition from a .by/ or .filter/ path segment.
type Filter struct {
	Col, Op, Val string
}

// Order is one ORDER BY item.
type Order struct {
	Col  string
	Desc bool
}

// Query is a pipeline of path segments pushed down into a single SQL statement.
type Query struct {
	Filters []Filter
	Orders  []Order
	Limit   int  // 0 = no limit
	Last    bool // take the last Limit rows instead of the first
	Columns []string
}

var filterOps = map[string]string{
	"eq": "=", "ne": "<>", "lt": "<", "le": "<=", "gt": ">", "ge": ">=",
	"like": "like", "ilike": "ilike",
}

// ValidOp reports whether op is a supported .filter operator.
func ValidOp(op string) bool { _, ok := filterOps[op]; return ok }

// FilterOps lists the supported .filter operators.
func FilterOps() []string {
	out := make([]string, 0, len(filterOps))
	for k := range filterOps {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// build returns "select <sel> from t where ... order by ... limit ..." and its args.
// Every identifier is checked against the catalog and quoted; every value is a parameter.
func (s *Store) build(t *TableInfo, q Query, sel string, withLimit bool) (string, []any, error) {
	var where []string
	var args []any
	for _, f := range q.Filters {
		c, ok := t.col(f.Col)
		if !ok {
			return "", nil, syscall.ENOENT
		}
		op, ok := filterOps[f.Op]
		if !ok {
			return "", nil, syscall.ENOENT
		}
		args = append(args, f.Val)
		if op == "like" || op == "ilike" {
			where = append(where, fmt.Sprintf("t.%s::text %s $%d", pq.QuoteIdentifier(c.Name), op, len(args)))
		} else {
			where = append(where, fmt.Sprintf("t.%s %s $%d::%s", pq.QuoteIdentifier(c.Name), op, len(args), c.Type))
		}
	}
	orders := q.Orders
	if len(orders) == 0 && t.PK != "" {
		orders = []Order{{Col: t.PK}}
	}
	var ob []string
	for _, o := range orders {
		if _, ok := t.col(o.Col); !ok {
			return "", nil, syscall.ENOENT
		}
		desc := o.Desc != (q.Last && withLimit && q.Limit > 0)
		dir := "asc"
		if desc {
			dir = "desc"
		}
		ob = append(ob, fmt.Sprintf("t.%s %s", pq.QuoteIdentifier(o.Col), dir))
	}
	sqlText := "select " + sel + " from " + t.fqn() + " t"
	if len(where) > 0 {
		sqlText += " where " + strings.Join(where, " and ")
	}
	if len(ob) > 0 {
		sqlText += " order by " + strings.Join(ob, ", ")
	}
	if withLimit && q.Limit > 0 {
		sqlText += fmt.Sprintf(" limit %d", q.Limit)
	}
	return sqlText, args, nil
}

func (s *Store) projection(t *TableInfo, q Query) (string, error) {
	if len(q.Columns) == 0 {
		return "t.*", nil
	}
	parts := make([]string, 0, len(q.Columns))
	for _, name := range q.Columns {
		if _, ok := t.col(name); !ok {
			return "", syscall.ENOENT
		}
		parts = append(parts, "t."+pq.QuoteIdentifier(name))
	}
	return strings.Join(parts, ", "), nil
}

func reverse[T any](xs []T) {
	for i, j := 0, len(xs)-1; i < j; i, j = i+1, j-1 {
		xs[i], xs[j] = xs[j], xs[i]
	}
}

// RowKeys returns the primary-key values (as text) selected by q, capped at max.
func (s *Store) RowKeys(ctx context.Context, t *TableInfo, q Query, max int) ([]string, error) {
	if t.PK == "" {
		return nil, nil
	}
	if q.Limit == 0 || q.Limit > max {
		q.Limit = max
	}
	inner, args, err := s.build(t, q, "t."+pq.QuoteIdentifier(t.PK)+"::text as k", true)
	if err != nil {
		return nil, err
	}
	keys, err := s.strings(ctx, inner, args...)
	if err != nil {
		return nil, castErr(err)
	}
	if q.Last {
		reverse(keys)
	}
	return keys, err
}

// RowSizes returns the size of each row file (pretty JSON, as Row renders
// it) for the rows selected by q, keyed by primary-key text.
func (s *Store) RowSizes(ctx context.Context, t *TableInfo, q Query, max int) (map[string]int, error) {
	if t.PK == "" {
		return nil, nil
	}
	if q.Limit == 0 || q.Limit > max {
		q.Limit = max
	}
	sel, err := s.projection(t, q)
	if err != nil {
		return nil, err
	}
	pk := pq.QuoteIdentifier(t.PK)
	if len(q.Columns) > 0 {
		sel = "t." + pk + " as \"__pgfs_key\", " + sel
	} else {
		sel = "t." + pk + " as \"__pgfs_key\", t.*"
	}
	inner, args, err := s.build(t, q, sel, true)
	if err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, "select x.\"__pgfs_key\"::text, row_to_json(x)::text from ("+inner+") x", args...)
	if err != nil {
		return nil, castErr(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var key, raw string
		if err := rows.Scan(&key, &raw); err != nil {
			return nil, err
		}
		out[key] = len(prettyJSON([]byte(stripKey(raw))))
	}
	return out, rows.Err()
}

// stripKey removes the leading "__pgfs_key" member that RowSizes adds.
func stripKey(raw string) string {
	const prefix = `{"__pgfs_key":`
	if !strings.HasPrefix(raw, prefix) {
		return raw
	}
	var v json.RawMessage
	dec := json.NewDecoder(strings.NewReader(raw[len(prefix):]))
	if err := dec.Decode(&v); err != nil {
		return raw
	}
	rest := raw[len(prefix)+int(dec.InputOffset()):]
	rest = strings.TrimPrefix(rest, ",")
	return "{" + rest
}

// Row returns one row as pretty JSON, or ENOENT. The row must also match q.
func (s *Store) Row(ctx context.Context, t *TableInfo, q Query, key string) ([]byte, error) {
	if t.PK == "" {
		return nil, syscall.ENOENT
	}
	pkCol, _ := t.col(t.PK)
	q.Filters = append(append([]Filter{}, q.Filters...), Filter{Col: pkCol.Name, Op: "eq", Val: key})
	sel, err := s.projection(t, q)
	if err != nil {
		return nil, err
	}
	inner, args, err := s.build(t, Query{Filters: q.Filters}, sel, false)
	if err != nil {
		return nil, err
	}
	var raw []byte
	err = s.DB.QueryRowContext(ctx, "select row_to_json(x)::text from ("+inner+") x", args...).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, syscall.ENOENT
	}
	if err != nil {
		return nil, castErr(err)
	}
	return prettyJSON(raw), nil
}

// castErr turns "invalid input syntax" errors (bad key in a path) into ENOENT.
func castErr(err error) error {
	var pe *pq.Error
	if errors.As(err, &pe) && (pe.Code == "22P02" || pe.Code == "22007" || pe.Code == "22008" || pe.Code == "22003") {
		return syscall.ENOENT
	}
	return err
}

func prettyJSON(raw []byte) []byte {
	var v json.RawMessage = raw
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return append(raw, '\n')
	}
	return append(b, '\n')
}

// Count returns the number of rows matching q (respecting limit).
func (s *Store) Count(ctx context.Context, t *TableInfo, q Query) (int64, error) {
	inner, args, err := s.build(t, q, "1", true)
	if err != nil {
		return 0, err
	}
	var n int64
	err = s.DB.QueryRowContext(ctx, "select count(*) from ("+inner+") x", args...).Scan(&n)
	return n, castErr(err)
}

// ExportJSON returns all selected rows as a JSON array (one row per line).
func (s *Store) ExportJSON(ctx context.Context, t *TableInfo, q Query) ([]byte, error) {
	sel, err := s.projection(t, q)
	if err != nil {
		return nil, err
	}
	inner, args, err := s.build(t, q, sel, true)
	if err != nil {
		return nil, err
	}
	lines, err := s.strings(ctx, "select row_to_json(x)::text from ("+inner+") x", args...)
	if err != nil {
		return nil, castErr(err)
	}
	if q.Last {
		reverse(lines)
	}
	var b strings.Builder
	b.WriteString("[")
	first := true
	for _, line := range lines {
		if !first {
			b.WriteString(",")
		}
		b.WriteString("\n  ")
		b.WriteString(line)
		first = false
	}
	if !first {
		b.WriteString("\n")
	}
	b.WriteString("]\n")
	return []byte(b.String()), nil
}

// ExportDelimited returns the selected rows as CSV (sep=',') or TSV (sep='\t'),
// with a header line. NULL is written as an empty field.
func (s *Store) ExportDelimited(ctx context.Context, t *TableInfo, q Query, sep rune) ([]byte, error) {
	cols := q.Columns
	if len(cols) == 0 {
		for _, c := range t.Columns {
			cols = append(cols, c.Name)
		}
	}
	sels := make([]string, len(cols))
	for i, name := range cols {
		if _, ok := t.col(name); !ok {
			return nil, syscall.ENOENT
		}
		sels[i] = "t." + pq.QuoteIdentifier(name) + "::text"
	}
	inner, args, err := s.build(t, q, strings.Join(sels, ", "), true)
	if err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, inner, args...)
	if err != nil {
		return nil, castErr(err)
	}
	defer rows.Close()
	var recs [][]string
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		rec := make([]string, len(cols))
		for i, v := range vals {
			rec[i] = v.String
		}
		recs = append(recs, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if q.Last {
		reverse(recs)
	}
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	w.Comma = sep
	w.Write(cols)
	w.WriteAll(recs)
	return b.Bytes(), w.Error()
}

// DistinctValues lists up to max distinct values of col (for listing .by/<col>/).
func (s *Store) DistinctValues(ctx context.Context, t *TableInfo, q Query, col string, max int) ([]string, error) {
	if _, ok := t.col(col); !ok {
		return nil, syscall.ENOENT
	}
	inner, args, err := s.build(t, Query{Filters: q.Filters}, "t."+pq.QuoteIdentifier(col)+"::text as v", false)
	if err != nil {
		return nil, err
	}
	return s.strings(ctx, fmt.Sprintf("select distinct v from (%s) x where v is not null order by 1 limit %d", inner, max), args...)
}

// UpsertRow inserts or updates the row with primary key key from a JSON
// object. Only keys present in the object are written.
func (s *Store) UpsertRow(ctx context.Context, t *TableInfo, key string, obj []byte) error {
	return s.UpsertRows(ctx, t, []rowWrite{{key: key, obj: obj}})
}

type rowWrite struct {
	key string // "" = take the key from the object
	obj []byte
}

// ImportJSON upserts a JSON array of objects (or a single object) in one transaction.
func (s *Store) ImportJSON(ctx context.Context, t *TableInfo, data []byte) (int, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return 0, nil
	}
	var items []json.RawMessage
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return 0, syscall.EINVAL
		}
	} else {
		items = []json.RawMessage{json.RawMessage(trimmed)}
	}
	ws := make([]rowWrite, len(items))
	for i, it := range items {
		ws[i] = rowWrite{obj: it}
	}
	return len(ws), s.UpsertRows(ctx, t, ws)
}

// ImportDelimited upserts CSV/TSV with a header row. Empty fields become NULL.
func (s *Store) ImportDelimited(ctx context.Context, t *TableInfo, data []byte, sep rune) (int, error) {
	r := csv.NewReader(bytes.NewReader(data))
	r.Comma = sep
	r.FieldsPerRecord = -1
	recs, err := r.ReadAll()
	if err != nil {
		return 0, syscall.EINVAL
	}
	if len(recs) < 2 {
		return 0, nil
	}
	header := recs[0]
	var ws []rowWrite
	for _, rec := range recs[1:] {
		obj := map[string]any{}
		for i, h := range header {
			if i < len(rec) {
				if rec[i] == "" {
					obj[h] = nil
				} else {
					obj[h] = rec[i]
				}
			}
		}
		b, _ := json.Marshal(obj)
		ws = append(ws, rowWrite{obj: b})
	}
	return len(ws), s.UpsertRows(ctx, t, ws)
}

// UpsertRows writes rows in one transaction.
func (s *Store) UpsertRows(ctx context.Context, t *TableInfo, ws []rowWrite) error {
	if !t.Writable {
		return syscall.EROFS
	}
	pk, _ := t.col(t.PK)
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, w := range ws {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(w.obj, &obj); err != nil || obj == nil {
			return syscall.EINVAL
		}
		key := w.key
		if key == "" {
			raw, ok := obj[pk.Name]
			if !ok {
				return syscall.EINVAL
			}
			var v any
			if err := json.Unmarshal(raw, &v); err != nil || v == nil {
				return syscall.EINVAL
			}
			if str, ok := v.(string); ok {
				key = str
			} else {
				key = strings.TrimSpace(string(raw))
			}
		}
		// Make sure the object carries the key from the file name.
		if _, ok := obj[pk.Name]; !ok {
			kb, _ := json.Marshal(key)
			obj[pk.Name] = kb
		}
		cols := make([]string, 0, len(obj))
		for k := range obj {
			if _, ok := t.col(k); !ok {
				return syscall.EINVAL // unknown column
			}
			cols = append(cols, k)
		}
		sort.Strings(cols)
		body, _ := json.Marshal(obj)

		quoted := make([]string, len(cols))
		fromRec := make([]string, len(cols))
		for i, c := range cols {
			quoted[i] = pq.QuoteIdentifier(c)
			fromRec[i] = "r." + quoted[i]
		}
		var sets []string
		for _, c := range quoted {
			if c != pq.QuoteIdentifier(pk.Name) {
				sets = append(sets, c+" = r."+c)
			}
		}
		// UPDATE first, INSERT if nothing matched. (INSERT ... ON CONFLICT would
		// check NOT NULL columns of the proposed row before the conflict, which
		// makes partial updates impossible.)
		pkq := pq.QuoteIdentifier(pk.Name)
		update := ""
		if len(sets) > 0 {
			update = fmt.Sprintf("update %s t set %s from jsonb_populate_record(null::%s, $1::jsonb) r where t.%s = r.%s",
				t.fqn(), strings.Join(sets, ", "), t.fqn(), pkq, pkq)
		} else {
			update = fmt.Sprintf("select 1 from %s t, jsonb_populate_record(null::%s, $1::jsonb) r where t.%s = r.%s",
				t.fqn(), t.fqn(), pkq, pkq)
		}
		stmt := fmt.Sprintf("insert into %s (%s) select %s from jsonb_populate_record(null::%s, $1::jsonb) r",
			t.fqn(), strings.Join(quoted, ", "), strings.Join(fromRec, ", "), t.fqn())
		// If the key from the file name disagrees with the key in the body, refuse.
		if w.key != "" {
			var same bool
			chk := fmt.Sprintf("select (jsonb_populate_record(null::%s, $1::jsonb)).%s = $2::%s",
				t.fqn(), pq.QuoteIdentifier(pk.Name), pk.Type)
			if err := tx.QueryRowContext(ctx, chk, string(body), w.key).Scan(&same); err != nil {
				return castErrInval(err)
			}
			if !same {
				return syscall.EINVAL
			}
		}
		res, err := tx.ExecContext(ctx, update, string(body))
		if err != nil {
			return castErrInval(err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, stmt, string(body)); err != nil {
			return castErrInval(err)
		}
	}
	return tx.Commit()
}

func castErrInval(err error) error {
	var pe *pq.Error
	if errors.As(err, &pe) {
		switch pe.Code[:2] {
		case "22", "23":
			return syscall.EINVAL
		case "42":
			if pe.Code == "42501" {
				return syscall.EACCES
			}
		}
	}
	return err
}

// DeleteRow deletes the row with the given primary key.
func (s *Store) DeleteRow(ctx context.Context, t *TableInfo, key string) error {
	if !t.Writable {
		return syscall.EROFS
	}
	pk, _ := t.col(t.PK)
	res, err := s.DB.ExecContext(ctx, fmt.Sprintf("delete from %s where %s = $1::%s", t.fqn(), pq.QuoteIdentifier(pk.Name), pk.Type), key)
	if err != nil {
		return castErr(err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return syscall.ENOENT
	}
	return nil
}

// Describe returns a human-readable description of the table.
func (t *TableInfo) Describe(rows int64) []byte {
	var b strings.Builder
	kinds := map[string]string{"r": "table", "p": "partitioned table", "v": "view", "m": "materialized view", "f": "foreign table"}
	fmt.Fprintf(&b, "name:     %s.%s\nkind:     %s\nrows:     %d\nwritable: %v\n", t.Schema, t.Table, kinds[t.Kind], rows, t.Writable)
	if t.PK != "" {
		fmt.Fprintf(&b, "key:      %s\n", t.PK)
	} else {
		b.WriteString("key:      (none - rows are only available via .export)\n")
	}
	b.WriteString("columns:\n")
	for _, c := range t.Columns {
		fmt.Fprintf(&b, "  %-24s %s\n", c.Name, c.Type)
	}
	return []byte(b.String())
}
