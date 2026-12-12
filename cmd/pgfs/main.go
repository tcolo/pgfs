// Command pgfs mounts a PostgreSQL database as a versioned filesystem.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/tcolo/pgfs/internal/fusefs"
	"github.com/tcolo/pgfs/internal/nfsfs"
	"github.com/tcolo/pgfs/internal/store"
	"github.com/tcolo/pgfs/internal/vfs"
)

var version = "0.2.0-dev"

const usage = `pgfs - a versioned filesystem stored in PostgreSQL

usage:
  pgfs init       [flags] <dsn>                 install the pgfs schema
  pgfs mount      [flags] <dsn> <mountpoint>    mount (installs the schema if needed)
                                                macOS: built-in NFS server, no macFUSE needed
                                                Linux: FUSE (or --backend nfs)
  pgfs log        [flags] <dsn>                 show recent operations
  pgfs savepoint  [flags] <dsn> <name>          create a savepoint
  pgfs savepoints [flags] <dsn>                 list savepoints
  pgfs undo       [flags] <dsn> <savepoint|log-ID> [--apply]
  pgfs prune      [flags] <dsn> --older-than 720h
  pgfs version

<dsn> is a libpq connection string or URL; it may be omitted when PGFS_DSN is set.
Every flag can also be set as an environment variable: --auto-savepoint -> PGFS_AUTO_SAVEPOINT.

Run "pgfs <command> -h" for the flags of a command.
`

func main() {
	log.SetFlags(log.LstdFlags)
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "init":
		err = cmdInit(args)
	case "mount":
		err = cmdMount(args)
	case "log":
		err = cmdLog(args)
	case "savepoint":
		err = cmdSavepoint(args)
	case "savepoints":
		err = cmdSavepoints(args)
	case "undo":
		err = cmdUndo(args)
	case "prune":
		err = cmdPrune(args)
	case "version", "--version", "-v":
		fmt.Println("pgfs", version)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "pgfs: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgfs:", err)
		os.Exit(1)
	}
}

type common struct {
	schema string
	user   string
}

func newFlags(name string) (*flag.FlagSet, *common) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	c := &common{}
	fs.StringVar(&c.schema, "schema", "pgfs", "schema that holds the filesystem")
	fs.StringVar(&c.user, "user", defaultUser(), "user name recorded in the operation log")
	return fs, c
}

func defaultUser() string {
	if u, err := user.Current(); err == nil {
		return u.Username
	}
	return ""
}

// parse handles flags anywhere on the command line and applies PGFS_* env defaults.
func parse(fs *flag.FlagSet, args []string) []string {
	fs.VisitAll(func(f *flag.Flag) {
		env := "PGFS_" + upperSnake(f.Name)
		if v, ok := os.LookupEnv(env); ok {
			_ = f.Value.Set(v)
		}
	})
	var pos []string
	for len(args) > 0 {
		_ = fs.Parse(args)
		args = fs.Args()
		if len(args) > 0 {
			pos = append(pos, args[0])
			args = args[1:]
		}
	}
	return pos
}

func upperSnake(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c == '-':
			b[i] = '_'
		case c >= 'a' && c <= 'z':
			b[i] = c - 32
		}
	}
	return string(b)
}

func dsnArg(pos []string, want int) (string, []string, error) {
	if len(pos) == want {
		return pos[0], pos[1:], nil
	}
	if len(pos) == want-1 {
		if d := os.Getenv("PGFS_DSN"); d != "" {
			return d, pos, nil
		}
	}
	return "", nil, errors.New("wrong number of arguments (see pgfs help)")
}

func open(ctx context.Context, dsn string, c *common, install bool) (*store.Store, error) {
	s, err := store.Open(ctx, dsn, c.schema)
	if err != nil {
		return nil, err
	}
	s.User = c.user
	ok, err := s.Installed(ctx)
	if err != nil {
		s.Close()
		return nil, err
	}
	if install || !ok {
		if !install {
			s.Close()
			return nil, fmt.Errorf("schema %q has no pgfs filesystem; run pgfs init first", c.schema)
		}
		if err := s.Install(ctx); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

func cmdInit(args []string) error {
	fs, c := newFlags("init")
	dsn, _, err := dsnArg(parse(fs, args), 1)
	if err != nil {
		return err
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, true)
	if err != nil {
		return err
	}
	defer s.Close()
	fmt.Printf("pgfs schema %q is ready\n", c.schema)
	return nil
}

func cmdMount(args []string) error {
	fs, c := newFlags("mount")
	backend := fs.String("backend", defaultBackend, "fuse (Linux; macOS with macFUSE) or nfs (macOS default: no kernel extension needed)")
	cache := fs.Duration("cache", time.Second, "attribute/content cache time (0 = always ask PostgreSQL)")
	auto := fs.Duration("auto-savepoint", 30*time.Minute, "create a savepoint after this much idle time (0 = off)")
	allowOther := fs.Bool("allow-other", false, "fuse: let other users access the mount (needs user_allow_other in /etc/fuse.conf)")
	noTables := fs.Bool("no-tables", false, "do not expose ordinary tables under /.tables")
	readOnly := fs.Bool("read-only", false, "mount read-only")
	pageCache := fs.Bool("page-cache", false, "fuse: let readers use the kernel page cache (faster; a read racing a write may mix versions)")
	nfsAddr := fs.String("nfs-addr", "127.0.0.1:0", "nfs: address for the built-in NFS server (port 0 = pick one)")
	nfsFlush := fs.Duration("nfs-flush", 500*time.Millisecond, "nfs: commit a file after this much write inactivity")
	noMount := fs.Bool("no-mount", false, "nfs: only run the server and print the mount command")
	storeMeta := fs.Bool("store-macos-metadata", false, "nfs: store .DS_Store and ._* files in PostgreSQL instead of memory")
	debug := fs.Bool("debug", false, "fuse: log every FUSE request")
	dsn, rest, err := dsnArg(parse(fs, args), 2)
	if err != nil {
		return err
	}
	mountpoint, err := filepath.Abs(rest[0])
	if err != nil {
		return err
	}
	if *backend != "fuse" && *backend != "nfs" {
		return fmt.Errorf("--backend must be fuse or nfs, not %q", *backend)
	}

	ctx := context.Background()
	s, err := open(ctx, dsn, c, true)
	if err != nil {
		return err
	}
	defer s.Close()
	s.AutoSavepoint = *auto
	v := vfs.New(s, vfs.Options{NoTables: *noTables})

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	if *backend == "nfs" {
		return mountNFS(v, mountpoint, c.schema, nfsOptions{
			addr: *nfsAddr, flush: *nfsFlush, cache: *cache, noMount: *noMount,
			readOnly: *readOnly, storeMeta: *storeMeta,
		}, sig)
	}

	srv, err := fusefs.Mount(mountpoint, v, fusefs.Config{
		CacheTimeout: *cache,
		AllowOther:   *allowOther,
		Debug:        *debug,
		ReadOnly:     *readOnly,
		PageCache:    *pageCache,
		FsName:       "pgfs:" + c.schema,
	})
	if err != nil {
		if runtime.GOOS == "darwin" {
			return fmt.Errorf("mount %s: %w (the fuse backend needs macFUSE; use --backend nfs to mount without it)", mountpoint, err)
		}
		return fmt.Errorf("mount %s: %w", mountpoint, err)
	}
	log.Printf("pgfs: mounted schema %q at %s via FUSE (Ctrl-C or umount to stop)", c.schema, mountpoint)
	go func() {
		<-sig
		log.Printf("pgfs: unmounting %s", mountpoint)
		if err := srv.Unmount(); err != nil {
			log.Printf("pgfs: unmount: %v (is the mount busy?)", err)
		}
	}()
	srv.Wait()
	return nil
}

type nfsOptions struct {
	addr      string
	flush     time.Duration
	cache     time.Duration
	noMount   bool
	readOnly  bool
	storeMeta bool
}

func mountNFS(v *vfs.FS, mountpoint, schema string, o nfsOptions, sig chan os.Signal) error {
	srv, err := nfsfs.Serve(o.addr, v, nfsfs.Config{
		FlushAfter:    o.flush,
		CacheTTL:      o.cache,
		StoreMetadata: o.storeMeta,
		ReadOnly:      o.readOnly,
		Cred:          vfs.Cred{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())},
	})
	if err != nil {
		return fmt.Errorf("nfs server: %w", err)
	}
	defer srv.Close()
	cmd := nfsMountCommand(srv.Port(), mountpoint, o.readOnly)

	if o.noMount || cmd == nil {
		log.Printf("pgfs: NFS server for schema %q listening on %s", schema, srv.Addr())
		if cmd != nil {
			log.Printf("pgfs: mount it with:\n    %s", strings.Join(cmd.Args, " "))
		}
		<-sig
		log.Printf("pgfs: stopping (committing pending writes)")
		return nil
	}

	if err := os.MkdirAll(mountpoint, 0o755); err != nil {
		return err
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %v: %s", strings.Join(cmd.Args, " "), err, strings.TrimSpace(string(out)))
	}
	log.Printf("pgfs: mounted schema %q at %s via NFS on %s (Ctrl-C or umount to stop)", schema, mountpoint, srv.Addr())

	// Stop when the user unmounts (e.g. ejects it in Finder) or presses Ctrl-C.
	gone := make(chan struct{})
	go func() {
		for {
			time.Sleep(2 * time.Second)
			if !isMountPoint(mountpoint) {
				close(gone)
				return
			}
		}
	}()
	select {
	case <-sig:
		srv.FS.FlushAll()
		log.Printf("pgfs: unmounting %s", mountpoint)
		var lastErr error
		for _, u := range unmountCommands(mountpoint) {
			out, err := u.CombinedOutput()
			if err == nil {
				lastErr = nil
				break
			}
			lastErr = fmt.Errorf("%s: %v: %s", strings.Join(u.Args, " "), err, strings.TrimSpace(string(out)))
		}
		if lastErr != nil {
			log.Printf("pgfs: %v", lastErr)
		}
	case <-gone:
		log.Printf("pgfs: %s was unmounted; stopping", mountpoint)
	}
	return nil
}

func cmdLog(args []string) error {
	fs, c := newFlags("log")
	n := fs.Int("n", 30, "number of entries")
	dsn, _, err := dsnArg(parse(fs, args), 1)
	if err != nil {
		return err
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, false)
	if err != nil {
		return err
	}
	defer s.Close()
	es, err := s.Log(ctx, *n)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tAT\tUSER\tOP\tPATH")
	for _, e := range es {
		who := e.AppUser
		if who == "" {
			who = e.DBUser
		}
		p := e.Path
		if e.OldPath != "" {
			p = e.OldPath + " -> " + e.Path
		}
		if e.UndoOf != 0 {
			p += fmt.Sprintf("  (undo of %d)", e.UndoOf)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", e.ID, e.At.Local().Format("2006-01-02 15:04:05"), who, e.Op, p)
	}
	return tw.Flush()
}

func cmdSavepoint(args []string) error {
	fs, c := newFlags("savepoint")
	dsn, rest, err := dsnArg(parse(fs, args), 2)
	if err != nil {
		return err
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, false)
	if err != nil {
		return err
	}
	defer s.Close()
	sp, err := s.CreateSavepoint(ctx, rest[0])
	if errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("savepoint %q already exists", rest[0])
	}
	if err != nil {
		return err
	}
	fmt.Printf("savepoint %q at log id %d\n", sp.Name, sp.LogID)
	return nil
}

func cmdSavepoints(args []string) error {
	fs, c := newFlags("savepoints")
	dsn, _, err := dsnArg(parse(fs, args), 1)
	if err != nil {
		return err
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, false)
	if err != nil {
		return err
	}
	defer s.Close()
	list, err := s.Savepoints(ctx)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tLOG ID\tAT\tBY\tAUTO")
	for _, sp := range list {
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%v\n", sp.Name, sp.LogID, sp.At.Local().Format("2006-01-02 15:04:05"), sp.CreatedBy, sp.Auto)
	}
	return tw.Flush()
}

func cmdUndo(args []string) error {
	fs, c := newFlags("undo")
	apply := fs.Bool("apply", false, "perform the undo (default: preview only)")
	dsn, rest, err := dsnArg(parse(fs, args), 2)
	if err != nil {
		return err
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, false)
	if err != nil {
		return err
	}
	defer s.Close()
	target, err := s.ResolveUndoTarget(ctx, rest[0])
	if err != nil {
		return fmt.Errorf("unknown savepoint or log id %q", rest[0])
	}
	if !*apply {
		ops, err := s.UndoPreview(ctx, target)
		if err != nil {
			return err
		}
		fmt.Print(vfs.FormatUndoPreview(rest[0], target, ops))
		fmt.Println("# (preview only; re-run with --apply)")
		return nil
	}
	n, err := s.Undo(ctx, target)
	if err != nil {
		return err
	}
	fmt.Printf("reverted %d operation(s)\n", n)
	return nil
}

func cmdPrune(args []string) error {
	fs, c := newFlags("prune")
	older := fs.Duration("older-than", 0, "delete history older than this (e.g. 720h)")
	dsn, _, err := dsnArg(parse(fs, args), 1)
	if err != nil {
		return err
	}
	if *older <= 0 {
		return errors.New("--older-than is required")
	}
	ctx := context.Background()
	s, err := open(ctx, dsn, c, false)
	if err != nil {
		return err
	}
	defer s.Close()
	logs, versions, err := s.Prune(ctx, time.Now().Add(-*older))
	if err != nil {
		return err
	}
	fmt.Printf("pruned %s log entries and %s versions\n", strconv.FormatInt(logs, 10), strconv.FormatInt(versions, 10))
	return nil
}
