package nfsfs_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/tcolo/pgfs/internal/nfsfs"
	"github.com/tcolo/pgfs/internal/store"
	"github.com/tcolo/pgfs/internal/testutil"
	"github.com/tcolo/pgfs/internal/vfs"
)

const flush = 200 * time.Millisecond

func serve(t *testing.T) (*nfsc.Target, *vfs.FS, *store.Store, *nfsfs.Server) {
	t.Helper()
	s := testutil.Store(t)
	v := vfs.New(s, vfs.Options{})
	srv, err := nfsfs.Serve("127.0.0.1:0", v, nfsfs.Config{FlushAfter: flush, Cred: vfs.Cred{UID: 501, GID: 20}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	c, err := rpc.DialTCP("tcp", srv.Addr(), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	var m nfsc.Mount
	m.Client = c
	target, err := m.Mount("/", rpc.AuthNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Unmount() })
	return target, v, s, srv
}

func writeFile(t *testing.T, tg *nfsc.Target, p string, data []byte) {
	t.Helper()
	f, err := tg.OpenFile(p, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", p, err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", p, err)
	}
}

func readFile(t *testing.T, tg *nfsc.Target, p string) []byte {
	t.Helper()
	f, err := tg.Open(p)
	if err != nil {
		t.Fatalf("open %s: %v", p, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return b
}

func waitFlush() { time.Sleep(flush + 300*time.Millisecond) }

func TestNFSFiles(t *testing.T) {
	tg, v, s, _ := serve(t)
	ctx := context.Background()

	if _, err := tg.Mkdir("docs", 0o755); err != nil {
		t.Fatal(err)
	}
	// A 3 MiB file arrives as several WRITE RPCs...
	big := bytes.Repeat([]byte("pgfs-nfs-"), 3*1024*1024/9)
	writeFile(t, tg, "docs/big.bin", big)

	// ...the client sees its own data at once...
	if got := readFile(t, tg, "docs/big.bin"); !bytes.Equal(got, big) {
		t.Fatalf("read-back mismatch: %d bytes", len(got))
	}
	// ...while PostgreSQL still has the committed (empty) version.
	if b, _ := v.ReadFile(ctx, "/docs/big.bin"); len(b) != 0 {
		t.Fatalf("committed too early: %d bytes", len(b))
	}
	waitFlush()
	if b, _ := v.ReadFile(ctx, "/docs/big.bin"); !bytes.Equal(b, big) {
		t.Fatalf("not committed: %d bytes", len(b))
	}
	// All those WRITE RPCs became a single versioned write.
	log, _ := s.Log(ctx, 100)
	var ops []string
	for _, e := range log {
		ops = append(ops, e.Op+" "+e.Path)
	}
	if got := strings.Join(ops, ", "); got != "mkdir /docs, create /docs/big.bin, write /docs/big.bin" {
		t.Fatalf("oplog: %s", got)
	}

	// Rename, listing with sizes, overwrite, remove, rmdir.
	writeFile(t, tg, "docs/a.txt", []byte("hello"))
	if err := tg.Rename("docs/a.txt", "docs/b.txt"); err != nil {
		t.Fatal(err)
	}
	if got := string(readFile(t, tg, "docs/b.txt")); got != "hello" {
		t.Fatalf("after rename %q", got)
	}
	ents, err := tg.ReadDirPlus("docs")
	if err != nil {
		t.Fatal(err)
	}
	sizes := map[string]int64{}
	for _, e := range ents {
		sizes[e.Name()] = e.Size()
	}
	if sizes["b.txt"] != 5 || sizes["big.bin"] != int64(len(big)) {
		t.Fatalf("listing sizes %v", sizes)
	}
	if err := tg.Remove("docs/b.txt"); err != nil {
		t.Fatal(err)
	}
	if err := tg.Remove("docs/big.bin"); err != nil {
		t.Fatal(err)
	}
	if err := tg.RmDir("docs"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Stat(ctx, "/docs"); err == nil {
		t.Fatal("docs still exists")
	}

	// Ownership comes from the configured credentials.
	writeFile(t, tg, "owned", []byte("x"))
	a, _ := v.Stat(ctx, "/owned")
	if a.UID != 501 || a.GID != 20 {
		t.Fatalf("owner %d:%d", a.UID, a.GID)
	}
}

func TestNFSMacMetadataStaysInMemory(t *testing.T) {
	tg, v, _, _ := serve(t)
	ctx := context.Background()
	writeFile(t, tg, ".DS_Store", []byte("finder junk"))
	writeFile(t, tg, "._photo.jpg", []byte("appledouble"))
	if got := string(readFile(t, tg, ".DS_Store")); got != "finder junk" {
		t.Fatalf("read back %q", got)
	}
	waitFlush()
	for _, p := range []string{"/.DS_Store", "/._photo.jpg"} {
		if _, err := v.Stat(ctx, p); err == nil {
			t.Fatalf("%s was stored in PostgreSQL", p)
		}
	}
	if err := tg.Remove(".DS_Store"); err != nil {
		t.Fatal(err)
	}
}

func TestNFSHistoryUndoAndTables(t *testing.T) {
	tg, v, s, _ := serve(t)
	ctx := context.Background()

	writeFile(t, tg, "note.md", []byte("v1"))
	waitFlush()
	if _, err := tg.Mkdir(".savepoints/before", 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, tg, "note.md", []byte("v2 - a longer second version"))
	writeFile(t, tg, "junk.txt", []byte("junk"))
	waitFlush()

	// History is browsable over NFS.
	ents, err := tg.ReadDirPlus(".history/note.md")
	if err != nil || len(ents) == 0 {
		t.Fatalf("history: %v %d", err, len(ents))
	}

	// Undo with a plain write of "apply".
	writeFile(t, tg, ".undo/before", []byte("apply\n"))
	waitFlush()
	if b, _ := v.ReadFile(ctx, "/note.md"); string(b) != "v1" {
		t.Fatalf("after undo %q", b)
	}
	if _, err := v.Stat(ctx, "/junk.txt"); err == nil {
		t.Fatal("junk survived undo")
	}

	// Data-first: create a row by writing a new JSON file.
	sch := s.Schema + "_d"
	testutil.Exec(t, s, "create schema "+pq.QuoteIdentifier(sch))
	t.Cleanup(func() { s.DB.Exec("drop schema " + pq.QuoteIdentifier(sch) + " cascade") })
	testutil.Exec(t, s, fmt.Sprintf("create table %s.t (id int primary key, name text not null)", pq.QuoteIdentifier(sch)))
	base := ".tables/" + sch + "/t/"
	writeFile(t, tg, base+"7.json", []byte(`{"name":"via nfs"}`))
	waitFlush()
	var name string
	if err := s.DB.QueryRow(fmt.Sprintf("select name from %s.t where id = 7", pq.QuoteIdentifier(sch))).Scan(&name); err != nil || name != "via nfs" {
		t.Fatalf("row: %q %v", name, err)
	}
	if got := string(readFile(t, tg, base+".export.csv")); got != "id,name\n7,via nfs\n" {
		t.Fatalf("export %q", got)
	}
	ents, err = tg.ReadDirPlus(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if e.Name() == "7.json" {
			want, _ := v.ReadFile(ctx, "/"+base+"7.json")
			if e.Size() != int64(len(want)) {
				t.Fatalf("row size in listing %d, want %d", e.Size(), len(want))
			}
		}
	}
	_ = os.ErrNotExist
}
