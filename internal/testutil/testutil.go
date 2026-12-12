// Package testutil gives tests a fresh pgfs schema in a real PostgreSQL.
//
// Set PGFS_TEST_DSN to a database the tests may create schemas in, e.g.
//
//	PGFS_TEST_DSN="host=/tmp user=postgres dbname=pgfs_test sslmode=disable" go test ./...
//
// Tests are skipped when it is not set.
package testutil

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/tcolo/pgfs/internal/store"
)

// Store returns a store on a new, uniquely named schema that is dropped
// when the test ends.
func Store(t testing.TB) *store.Store {
	t.Helper()
	dsn := os.Getenv("PGFS_TEST_DSN")
	if dsn == "" {
		t.Skip("PGFS_TEST_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("pgfs_test_%d_%d", time.Now().UnixNano()%1e9, rand.Intn(1e6))
	s, err := store.Open(ctx, dsn, schema)
	if err != nil {
		t.Fatal(err)
	}
	s.User = "tester"
	if err := s.Install(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.DB.Exec("drop schema " + pq.QuoteIdentifier(schema) + " cascade")
		s.Close()
	})
	return s
}

// Exec runs SQL on the store's database and fails the test on error.
func Exec(t testing.TB, s *store.Store, query string, args ...any) {
	t.Helper()
	if _, err := s.DB.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}
