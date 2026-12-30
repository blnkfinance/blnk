package blnk

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// commitCutter forwards connections to Postgres until it sees a COMMIT. It then
// closes that connection without a reply, and the client cannot tell whether
// the COMMIT was forwarded.
type commitCutter struct {
	listener net.Listener
	target   string
	forward  bool // whether Postgres receives the COMMIT
	stay     bool // whether later connections work

	mu  sync.Mutex
	cut bool
}

func (c *commitCutter) serve() {
	for {
		client, err := c.listener.Accept()
		if err != nil {
			return
		}
		c.mu.Lock()
		refused := c.cut && !c.stay
		c.mu.Unlock()
		server, err := net.Dial("tcp", c.target)
		if err != nil || refused {
			_ = client.Close()
			continue
		}
		go func() { _, _ = io.Copy(client, server) }()
		go c.relay(client, server)
	}
}

func (c *commitCutter) relay(client, server net.Conn) {
	defer func() { _ = client.Close(); _ = server.Close() }()
	buf := make([]byte, 64<<10)
	for {
		n, err := client.Read(buf)
		if err != nil {
			return
		}
		c.mu.Lock()
		cut := !c.cut && bytes.Contains(buf[:n], []byte("COMMIT\x00"))
		c.cut = c.cut || cut
		down := c.cut && !c.stay && !cut
		c.mu.Unlock()
		if down {
			return
		}
		if cut {
			_ = client.Close()
			if c.forward {
				_, _ = server.Write(buf[:n])
				_, _ = io.Copy(io.Discard, io.LimitReader(server, 1))
			}
			return
		}
		if _, err := server.Write(buf[:n]); err != nil {
			return
		}
	}
}

// A commit whose reply is lost is looked up before anyone acts on it: money
// that moved is never reported as failed, reversed or moved twice.
func TestLostCommitReply(t *testing.T) {
	for _, tc := range []struct {
		name          string
		forward, stay bool
		wantErr       bool
		wantUnknown   bool
		wantMoved     string
	}{
		{name: "committed", forward: true, stay: true, wantMoved: "3000"},
		{name: "not committed", stay: true, wantErr: true, wantMoved: "0"},
		{name: "database unreachable afterwards", forward: true, wantErr: true, wantUnknown: true, wantMoved: "3000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			dsn, err := url.Parse(b.Config().DataSource.Dns)
			require.NoError(t, err)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = listener.Close() })
			cutter := &commitCutter{listener: listener, target: dsn.Host, forward: tc.forward, stay: tc.stay}
			go cutter.serve()
			dsn.Host = listener.Addr().String()
			conn, err := sql.Open("postgres", dsn.String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			lossy := *ds.(*database.Datasource)
			lossy.Conn = conn
			b.datasource = &lossy

			items := []*model.Transaction{postingLeg(source.BalanceID, destination.BalanceID, 10), postingLeg(source.BalanceID, destination.BalanceID, 20)}
			for _, item := range items {
				item.AllowOverdraft = true
			}
			result, err := b.CreateBulkTransactions(context.Background(), &model.BulkTransactionRequest{Atomic: true, SkipQueue: true, Transactions: items})
			if tc.wantErr {
				require.Error(t, err)
				require.Equal(t, "failed", result.Status)
			} else {
				require.NoError(t, err)
			}
			if tc.wantUnknown {
				require.ErrorIs(t, err, database.ErrPostingOutcomeUnknown)
				require.Contains(t, result.Error, "not known whether the batch was recorded")
			}
			requireBalance(t, ds, destination.BalanceID, tc.wantMoved)

			// The same references are safe to send again.
			b.datasource = ds
			_, err = b.CreateBulkTransactions(context.Background(), &model.BulkTransactionRequest{Atomic: true, SkipQueue: true, Transactions: items})
			if tc.wantMoved == "0" {
				require.NoError(t, err)
			} else {
				require.True(t, IsDuplicateReferenceError(err))
			}
			requireBalance(t, ds, destination.BalanceID, "3000")
		})
	}
}
