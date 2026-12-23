// Package testdb gives a test its own copy of LobeHub's tables.
package testdb

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Open returns a pool for new tables and the address that leads to them.
func Open(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	address := os.Getenv("LOOP_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("LOOP_TEST_DATABASE_URL is not set")
	}
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	name, ctx := "test_"+strings.ToLower(rand.Text()), context.Background()
	admin, err := pgx.Connect(ctx, address)
	ok(err)
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+name)
	ok(err)
	u, err := url.Parse(address)
	ok(err)
	query := u.Query()
	query.Set("search_path", name)
	u.RawQuery = query.Encode()
	pool, err := pgxpool.New(ctx, u.String())
	ok(err)
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE")
		_ = admin.Close(ctx)
	})
	_, file, _, _ := runtime.Caller(0)
	tables, err := os.ReadFile(filepath.Join(filepath.Dir(file), "../store/schema.sql"))
	ok(err)
	_, err = pool.Exec(ctx, strings.ReplaceAll(string(tables), `"public".`, ""))
	ok(err)
	return pool, u.String()
}
