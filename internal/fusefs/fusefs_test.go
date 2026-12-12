package fusefs_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tcolo/pgfs/internal/fusefs"
	"github.com/tcolo/pgfs/internal/testutil"
	"github.com/tcolo/pgfs/internal/vfs"
)

func mount(t *testing.T) string {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	s := testutil.Store(t)
	dir := t.TempDir()
	srv, err := fusefs.Mount(dir, vfs.New(s, vfs.Options{}), fusefs.Config{CacheTimeout: 0})
	if err != nil {
		t.Skipf("cannot mount: %v", err)
	}
	t.Cleanup(func() {
		for i := 0; i < 20; i++ {
			if srv.Unmount() == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	return dir
}

func TestMountedOperations(t *testing.T) {
	m := mount(t)
	p := func(rel string) string { return filepath.Join(m, rel) }

	if err := os.MkdirAll(p("a/b"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Streamed write of a multi-megabyte file in many small chunks.
	big := bytes.Repeat([]byte("0123456789abcdef"), 256*1024) // 4 MiB
	f, err := os.Create(p("a/b/big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(big); off += 3000 {
		end := off + 3000
		if end > len(big) {
			end = len(big)
		}
		if _, err := f.Write(big[off:end]); err != nil {
			t.Fatal(err)
		}
	}
	if st, _ := f.Stat(); st.Size() != int64(len(big)) {
		t.Fatalf("fstat size while open: %d", st.Size())
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(p("a/b/big.bin"))
	if err != nil || !bytes.Equal(got, big) {
		t.Fatalf("big file mismatch (%d bytes, err %v)", len(got), err)
	}

	// Append, random-access overwrite, truncate.
	os.WriteFile(p("a/t.txt"), []byte("hello"), 0o644)
	af, _ := os.OpenFile(p("a/t.txt"), os.O_APPEND|os.O_WRONLY, 0)
	af.WriteString(" world")
	af.Close()
	rw, _ := os.OpenFile(p("a/t.txt"), os.O_RDWR, 0)
	rw.WriteAt([]byte("J"), 0)
	rw.Close()
	if b, _ := os.ReadFile(p("a/t.txt")); string(b) != "Jello world" {
		t.Fatalf("got %q", b)
	}
	os.Truncate(p("a/t.txt"), 5)
	if b, _ := os.ReadFile(p("a/t.txt")); string(b) != "Jello" {
		t.Fatalf("truncate %q", b)
	}

	// Editor-style save: write temp file, rename over the original.
	os.WriteFile(p("a/.t.txt.swp"), []byte("saved"), 0o600)
	if err := os.Rename(p("a/.t.txt.swp"), p("a/t.txt")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p("a/t.txt")); string(b) != "saved" {
		t.Fatalf("rename-over %q", b)
	}

	// Errors surface as the right errno.
	if err := os.Remove(p("a")); !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("rmdir non-empty: %v", err)
	}
	if err := os.Rename(p("a/t.txt"), p(".history/x")); err == nil {
		t.Fatal("rename into .history should fail")
	}

	// Shell tools work: grep -r, find, sed -i.
	out, err := exec.Command("grep", "-rl", "saved", m+"/a").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != p("a/t.txt") {
		t.Fatalf("grep: %v %s", err, out)
	}
	if out, err := exec.Command("sed", "-i", "s/saved/edited/", p("a/t.txt")).CombinedOutput(); err != nil {
		t.Fatalf("sed: %v %s", err, out)
	}
	if b, _ := os.ReadFile(p("a/t.txt")); string(b) != "edited" {
		t.Fatalf("sed result %q", b)
	}

	// History is visible through the mount and spans the rename-over.
	vers, err := os.ReadDir(p(".history/a/t.txt"))
	if err != nil || len(vers) < 4 {
		t.Fatalf("history: %v %d", err, len(vers))
	}

	// Undo through the mount with a plain shell redirect.
	if err := os.Mkdir(p(".savepoints/clean"), 0o755); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(p("a/junk"), []byte("junk"), 0o644)
	os.RemoveAll(p("a/b"))
	if out, err := exec.Command("sh", "-c", "echo apply > "+p(".undo/clean")).CombinedOutput(); err != nil {
		t.Fatalf("undo: %v %s", err, out)
	}
	if _, err := os.Stat(p("a/junk")); !os.IsNotExist(err) {
		t.Fatal("junk survived undo")
	}
	if got, _ := os.ReadFile(p("a/b/big.bin")); !bytes.Equal(got, big) {
		t.Fatal("big.bin not restored")
	}
}

// Readers must see either the old or the new content, never a mixture.
func TestAtomicWrites(t *testing.T) {
	m := mount(t)
	file := filepath.Join(m, "atomic.txt")
	a := bytes.Repeat([]byte("A"), 300_000)
	b := bytes.Repeat([]byte("B"), 300_000)
	os.WriteFile(file, a, 0o644)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	bad := make(chan string, 1)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, err := os.ReadFile(file)
				if err != nil {
					continue
				}
				if !bytes.Equal(got, a) && !bytes.Equal(got, b) {
					select {
					case bad <- fmt.Sprintf("torn read: len=%d first=%q last=%q As=%d", len(got), got[:min(1, len(got))], got[max(0, len(got)-1):], bytes.Count(got, []byte("A"))):
					default:
					}
					return
				}
			}
		}()
	}
	for i := 0; i < 20; i++ {
		data := a
		if i%2 == 0 {
			data = b
		}
		f, err := os.OpenFile(file, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			t.Fatal(err)
		}
		for off := 0; off < len(data); off += 65536 {
			end := off + 65536
			if end > len(data) {
				end = len(data)
			}
			f.Write(data[off:end])
			time.Sleep(time.Millisecond) // widen the window for a torn read
		}
		f.Close()
	}
	close(stop)
	wg.Wait()
	select {
	case msg := <-bad:
		t.Fatal(msg)
	default:
	}
}
