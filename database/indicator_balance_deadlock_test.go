package database

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	_ "github.com/lib/pq"
)

// TestCreateIndicatorBalancesForKeys_NoDeadlock runs many concurrent
// CreateIndicatorBalancesForKeys calls that name the same new @indicator
// balances in different orders, against a real Postgres. Before the keys were
// sorted, two INSERT ... ON CONFLICT (indicator, currency) DO NOTHING
// statements could each hold one new unique-index entry and wait on the
// other's: pq: deadlock detected.
func TestCreateIndicatorBalancesForKeys_NoDeadlock(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Postgres")
	}
	dsn := os.Getenv("BLNK_TEST_PG_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:password@localhost/blnk?sslmode=disable"
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Skipf("no Postgres: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Ping(); err != nil {
		t.Skipf("no Postgres: %v", err)
	}
	var ok bool
	if err := db.QueryRow("SELECT to_regclass('blnk.balances') IS NOT NULL").Scan(&ok); err != nil || !ok {
		t.Skip("blnk.balances not migrated")
	}
	db.SetMaxOpenConns(32)
	ds := Datasource{Conn: db}
	prefix := "@dl-" + fmt.Sprint(rand.Int63())
	defer func() {
		_, _ = db.Exec("DELETE FROM blnk.balances WHERE indicator LIKE $1", prefix+"%")
	}()

	const pool, workers, rounds = 20, 16, 30
	var deadlocks, other atomic.Int64
	var firstErr atomic.Value
	for r := 0; r < rounds; r++ {
		keys := make([]IndicatorKey, pool)
		for i := range keys {
			keys[i] = IndicatorKey{Indicator: fmt.Sprintf("%s-%d-%02d", prefix, r, i), Currency: "USD"}
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := 0; w < workers; w++ {
			mine := append([]IndicatorKey(nil), keys...)
			rng := rand.New(rand.NewSource(int64(r*workers + w)))
			rng.Shuffle(len(mine), func(i, j int) { mine[i], mine[j] = mine[j], mine[i] })
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, err := ds.CreateIndicatorBalancesForKeys(context.Background(), mine, "general_ledger_id"); err != nil {
					if strings.Contains(strings.ToLower(err.Error()+fmt.Sprint(errUnwrapAll(err))), "deadlock") {
						deadlocks.Add(1)
					} else {
						other.Add(1)
						firstErr.CompareAndSwap(nil, err.Error())
					}
				}
			}()
		}
		close(start)
		wg.Wait()
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM blnk.balances WHERE indicator LIKE $1", prefix+"%").Scan(&n); err != nil {
		t.Fatal(err)
	}
	t.Logf("deadlocks=%d other_errors=%d balances=%d", deadlocks.Load(), other.Load(), n)
	if deadlocks.Load() != 0 {
		t.Fatalf("%d deadlocks", deadlocks.Load())
	}
	if other.Load() != 0 {
		t.Fatalf("%d errors, first: %v", other.Load(), firstErr.Load())
	}
	if n != pool*rounds {
		t.Fatalf("want %d balances, got %d", pool*rounds, n)
	}
}

func errUnwrapAll(err error) string {
	var sb strings.Builder
	for e := err; e != nil; {
		sb.WriteString(e.Error())
		u, ok := e.(interface{ Unwrap() error })
		if !ok {
			break
		}
		e = u.Unwrap()
	}
	return sb.String()
}
