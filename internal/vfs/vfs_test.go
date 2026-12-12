package vfs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/tcolo/pgfs/internal/store"
	"github.com/tcolo/pgfs/internal/testutil"
	"github.com/tcolo/pgfs/internal/vfs"
)

var me = vfs.Cred{UID: 1000, GID: 1000}

func newFS(t *testing.T) (*vfs.FS, *store.Store) {
	s := testutil.Store(t)
	return vfs.New(s, vfs.Options{}), s
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, err error, want syscall.Errno) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func read(t *testing.T, f *vfs.FS, p string) string {
	t.Helper()
	b, err := f.ReadFile(context.Background(), p)
	must(t, err)
	return string(b)
}

func names(es []vfs.Entry) string {
	var out []string
	for _, e := range es {
		out = append(out, e.Name)
	}
	return strings.Join(out, ",")
}

func TestFileTree(t *testing.T) {
	f, _ := newFS(t)
	ctx := context.Background()

	must(t, f.Mkdir(ctx, "/docs", 0o755, me))
	wantErr(t, f.Mkdir(ctx, "/docs", 0o755, me), syscall.EEXIST)
	must(t, f.WriteFile(ctx, "/docs/a.txt", []byte("one"), 0o644, me))
	must(t, f.WriteFile(ctx, "/docs/a.txt", []byte("two"), 0o644, me))
	if got := read(t, f, "/docs/a.txt"); got != "two" {
		t.Fatalf("content %q", got)
	}
	a, err := f.Stat(ctx, "/docs/a.txt")
	must(t, err)
	if a.Kind != vfs.File || a.Size != 3 || a.Mode != 0o644 || a.UID != 1000 {
		t.Fatalf("attr %+v", a)
	}

	wantErr(t, f.WriteFile(ctx, "/nope/x", nil, 0o644, me), syscall.ENOENT)
	wantErr(t, f.WriteFile(ctx, "/docs/a.txt/x", nil, 0o644, me), syscall.ENOTDIR)
	wantErr(t, f.Rmdir(ctx, "/docs"), syscall.ENOTEMPTY)
	wantErr(t, f.Remove(ctx, "/docs"), syscall.EISDIR)

	// rename keeps identity; moving a dir into itself is refused
	must(t, f.Mkdir(ctx, "/docs/sub", 0o755, me))
	must(t, f.Rename(ctx, "/docs/a.txt", "/docs/sub/b.txt", false))
	b, _ := f.Stat(ctx, "/docs/sub/b.txt")
	if b.Ino != a.Ino {
		t.Fatal("rename changed inode")
	}
	wantErr(t, f.Rename(ctx, "/docs", "/docs/sub/docs", false), syscall.EINVAL)

	// rename over an existing file replaces it; NOREPLACE refuses
	must(t, f.WriteFile(ctx, "/docs/c.txt", []byte("c"), 0o644, me))
	wantErr(t, f.Rename(ctx, "/docs/c.txt", "/docs/sub/b.txt", true), syscall.EEXIST)
	must(t, f.Rename(ctx, "/docs/c.txt", "/docs/sub/b.txt", false))
	if got := read(t, f, "/docs/sub/b.txt"); got != "c" {
		t.Fatalf("after replace %q", got)
	}

	// symlinks, truncate, chmod
	_, err = f.Symlink(ctx, "sub/b.txt", "/docs/link", me)
	must(t, err)
	tgt, err := f.Readlink(ctx, "/docs/link")
	must(t, err)
	if tgt != "sub/b.txt" {
		t.Fatal(tgt)
	}
	size := int64(5)
	mode := uint32(0o600)
	must(t, f.SetAttr(ctx, "/docs/sub/b.txt", vfs.SetAttr{Size: &size, Mode: &mode}))
	if got := read(t, f, "/docs/sub/b.txt"); got != "c\x00\x00\x00\x00" {
		t.Fatalf("truncate grow %q", got)
	}

	es, err := f.ReadDir(ctx, "/")
	must(t, err)
	if got := names(es); got != ".history,.log,.savepoints,.undo,.tables,docs" {
		t.Fatalf("root listing %s", got)
	}
	// Reserved names cannot be created at the root.
	wantErr(t, f.WriteFile(ctx, "/.history", []byte("x"), 0o644, me), syscall.EROFS)
}

func TestHistoryAndLog(t *testing.T) {
	f, s := newFS(t)
	ctx := context.Background()
	must(t, f.Mkdir(ctx, "/n", 0o755, me))
	for _, v := range []string{"v1", "v2", "v3"} {
		must(t, f.WriteFile(ctx, "/n/file.md", []byte(v), 0o644, me))
	}
	must(t, f.Rename(ctx, "/n/file.md", "/n/renamed.md", false))

	// History follows the file across the rename, and the old name still works.
	for _, p := range []string{"/.history/n/renamed.md", "/.history/n/file.md"} {
		es, err := f.ReadDir(ctx, p)
		must(t, err)
		var contents []string
		for _, e := range es {
			contents = append(contents, read(t, f, p+"/"+e.Name))
		}
		if got := strings.Join(contents, "|"); got != "v1|v2|v3" {
			t.Fatalf("%s: versions %q", p, got)
		}
	}
	es, err := f.ReadDir(ctx, "/.history/n")
	must(t, err)
	if got := names(es); got != "file.md,renamed.md" {
		t.Fatalf("history dir %s", got)
	}

	// Direct SQL edits are versioned and logged too.
	testutil.Exec(t, s, fmt.Sprintf(`update %s.node set content = 'from sql' where name = 'renamed.md'`, pq.QuoteIdentifier(s.Schema)))
	log, err := s.Log(ctx, 100)
	must(t, err)
	var ops []string
	for _, e := range log {
		ops = append(ops, e.Op)
	}
	if got := strings.Join(ops, ","); got != "mkdir,create,write,write,rename,write" {
		t.Fatalf("ops %s", got)
	}
	last := log[len(log)-1]
	dir := fmt.Sprintf("/.log/%08d-write", last.ID)
	if got := read(t, f, dir+"/before"); got != "v3" {
		t.Fatalf("before %q", got)
	}
	if got := read(t, f, dir+"/after"); got != "from sql" {
		t.Fatalf("after %q", got)
	}
	if info := read(t, f, fmt.Sprintf("/.log/%08d-rename/info", log[4].ID)); !strings.Contains(info, "old_path: /n/file.md") || !strings.Contains(info, "user:     tester") {
		t.Fatalf("info %q", info)
	}
	_, err = f.Stat(ctx, "/.log/00000001-delete")
	wantErr(t, err, syscall.ENOENT)
}

func TestSavepointUndo(t *testing.T) {
	f, s := newFS(t)
	ctx := context.Background()
	must(t, f.Mkdir(ctx, "/p", 0o755, me))
	must(t, f.WriteFile(ctx, "/p/keep.txt", []byte("original"), 0o644, me))
	must(t, f.Mkdir(ctx, "/.savepoints/good", 0o755, me))
	wantErr(t, f.Mkdir(ctx, "/.savepoints/good", 0o755, me), syscall.EEXIST)

	// A messy sequence: edit, rename, delete, new subtree, swap names.
	must(t, f.WriteFile(ctx, "/p/keep.txt", []byte("changed"), 0o644, me))
	must(t, f.WriteFile(ctx, "/p/other.txt", []byte("other"), 0o644, me))
	must(t, f.Rename(ctx, "/p/keep.txt", "/p/tmp", false))
	must(t, f.Rename(ctx, "/p/other.txt", "/p/keep.txt", false))
	must(t, f.Rename(ctx, "/p/tmp", "/p/other.txt", false))
	must(t, f.Mkdir(ctx, "/p/deep", 0o755, me))
	must(t, f.WriteFile(ctx, "/p/deep/x", []byte("x"), 0o644, me))
	must(t, f.Remove(ctx, "/p/other.txt"))

	preview := read(t, f, "/.undo/good")
	if !strings.Contains(preview, "reverts 8 operation(s)") {
		t.Fatalf("preview %q", preview)
	}
	wantErr(t, f.WriteFile(ctx, "/.undo/good", []byte("yes please"), 0o644, me), syscall.EINVAL)
	must(t, f.WriteFile(ctx, "/.undo/good", []byte("apply\n"), 0o644, me))

	es, err := f.ReadDir(ctx, "/p")
	must(t, err)
	if names(es) != "keep.txt" || read(t, f, "/p/keep.txt") != "original" {
		t.Fatalf("after undo: %s %q", names(es), read(t, f, "/p/keep.txt"))
	}

	// The undo is itself logged, so it can be undone.
	sp, err := s.CreateSavepoint(ctx, "after-undo")
	must(t, err)
	_ = sp
	log, _ := s.Log(ctx, 1)
	undoneUpTo := log[0].ID - 8 // the state right before the undo started
	_, err = s.Undo(ctx, undoneUpTo)
	must(t, err)
	es, _ = f.ReadDir(ctx, "/p")
	if names(es) != "deep,keep.txt" || read(t, f, "/p/keep.txt") != "other" {
		t.Fatalf("after redo: %s", names(es))
	}

	must(t, f.Rmdir(ctx, "/.savepoints/good"))
	_, err = f.Stat(ctx, "/.undo/good")
	wantErr(t, err, syscall.ENOENT)
}

func TestAutoSavepoint(t *testing.T) {
	f, s := newFS(t)
	ctx := context.Background()
	s.AutoSavepoint = 300 * time.Millisecond
	must(t, f.WriteFile(ctx, "/a", []byte("1"), 0o644, me))
	must(t, f.WriteFile(ctx, "/a", []byte("2"), 0o644, me))
	time.Sleep(400 * time.Millisecond)
	must(t, f.WriteFile(ctx, "/a", []byte("3"), 0o644, me))
	sps, err := s.Savepoints(ctx)
	must(t, err)
	if len(sps) != 1 || !sps[0].Auto || sps[0].LogID != 2 {
		t.Fatalf("savepoints %+v", sps)
	}
}

func TestTables(t *testing.T) {
	f, s := newFS(t)
	ctx := context.Background()
	tbl := s.Schema + "_data"
	q := pq.QuoteIdentifier(tbl)
	testutil.Exec(t, s, "create schema "+q)
	t.Cleanup(func() { s.DB.Exec("drop schema " + q + " cascade") })
	testutil.Exec(t, s, "create table "+q+`.items (sku text primary key, qty int not null, tag text)`)
	testutil.Exec(t, s, "insert into "+q+`.items values ('a/1', 5, 'x'), ('b', 2, 'y'), ('c', 9, 'x'), ('.d', 1, null)`)
	testutil.Exec(t, s, "create view "+q+`.v as select sku from `+q+`.items`)
	base := "/.tables/" + tbl + "/items"

	es, err := f.ReadDir(ctx, base)
	must(t, err)
	got := names(es)
	for _, want := range []string{".by", ".export.csv", ".import.json", "%2Ed.json", "a%2F1.json", "b.json", "c.json"} {
		if !strings.Contains(","+got+",", ","+want+",") {
			t.Fatalf("listing %s lacks %s", got, want)
		}
	}
	if r := read(t, f, base+"/a%2F1.json"); !strings.Contains(r, `"qty": 5`) {
		t.Fatalf("row %q", r)
	}
	if r := read(t, f, base+"/.by/tag/x/.order/-qty/.columns/sku,qty/.export.csv"); r != "sku,qty\nc,9\na/1,5\n" {
		t.Fatalf("pipeline %q", r)
	}
	if r := read(t, f, base+"/.filter/qty/gt/1/.last/2/.export.tsv"); r != "sku\tqty\ttag\nb\t2\ty\nc\t9\tx\n" {
		t.Fatalf("last %q", r)
	}
	if r := read(t, f, base+"/.filter/qty/ge/2/.count"); r != "3\n" {
		t.Fatalf("count %q", r)
	}
	_, err = f.Stat(ctx, base+"/.by/nosuchcol/1")
	wantErr(t, err, syscall.ENOENT)
	_, err = f.Stat(ctx, base+"/.filter/qty/drop/1")
	wantErr(t, err, syscall.ENOENT)
	// A value that does not parse as the column type is simply "not found".
	_, err = f.ReadDir(ctx, base+"/.by/qty/notanumber")
	wantErr(t, err, syscall.ENOENT)

	// Writes: partial update, insert, imports, delete.
	must(t, f.WriteFile(ctx, base+"/b.json", []byte(`{"qty": 20}`), 0o644, me))
	must(t, f.WriteFile(ctx, base+"/e.json", []byte(`{"qty": 1, "tag": "new"}`), 0o644, me))
	wantErr(t, f.WriteFile(ctx, base+"/f.json", []byte(`{"tag": "no qty"}`), 0o644, me), syscall.EINVAL)
	wantErr(t, f.WriteFile(ctx, base+"/g.json", []byte(`{"sku": "other", "qty": 1}`), 0o644, me), syscall.EINVAL)
	wantErr(t, f.WriteFile(ctx, base+"/g.json", []byte(`{"qty": 1, "evil\"; drop table x; --": 1}`), 0o644, me), syscall.EINVAL)
	must(t, f.WriteFile(ctx, base+"/.import.csv", []byte("sku,qty,tag\nh,3,\ni,4,z\n"), 0o644, me))
	must(t, f.WriteFile(ctx, base+"/.import.json", []byte(`[{"sku":"j","qty":7},{"sku":"b","qty":21}]`), 0o644, me))
	must(t, f.Remove(ctx, base+"/c.json"))
	wantErr(t, f.Remove(ctx, base+"/c.json"), syscall.ENOENT)

	r := read(t, f, base+"/.columns/sku,qty,tag/.export.csv")
	want := "sku,qty,tag\n.d,1,\na/1,5,x\nb,21,y\ne,1,new\nh,3,\ni,4,z\nj,7,\n"
	if r != want {
		t.Fatalf("final table\n%s\nwant\n%s", r, want)
	}

	// Views are readable but have no row files and are not writable.
	es, err = f.ReadDir(ctx, "/.tables/"+tbl+"/v")
	must(t, err)
	for _, e := range es {
		if (strings.HasSuffix(e.Name, ".json") && !strings.HasPrefix(e.Name, ".")) || strings.HasPrefix(e.Name, ".import") {
			t.Fatalf("view listing %s", names(es))
		}
	}
	_, err = f.CreateFile(ctx, "/.tables/"+tbl+"/v/x.json", 0o644, me)
	if err == nil {
		t.Fatal("view row create should fail")
	}
	// The pgfs schema itself is hidden.
	_, err = f.Stat(ctx, "/.tables/"+s.Schema)
	wantErr(t, err, syscall.ENOENT)
}
