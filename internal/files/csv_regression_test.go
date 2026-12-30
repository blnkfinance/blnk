/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package files

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const csvHeader = "ID,Amount,Date,Currency,Reference,Description\n"

func TestProcessCSVRejectsUnreadableValues(t *testing.T) {
	const timestamp = "2026-12-01T10:00:00Z"
	for _, tc := range []struct{ amount, date, invalid string }{
		{"1,500.00", timestamp, "1,500.00"},
		{"NGN1500", timestamp, "NGN1500"},
		{"(1500.00)", timestamp, "(1500.00)"},
		{"NaN", timestamp, "NaN"},
		{"-Inf", timestamp, "-Inf"},
		{"1e400", timestamp, "1e400"},
		{"1e-400", timestamp, "1e-400"},
		{"1500", "2026-12-01", "2026-12-01"},
		{"1500", "2026-02-30T10:00:00Z", "2026-02-30T10:00:00Z"},
	} {
		t.Run(tc.invalid, func(t *testing.T) {
			c := &collector{}
			body := csvHeader + fmt.Sprintf("payment-7,%q,%s,NGN,r1,pay\n", tc.amount, tc.date)
			n, err := ProcessCSV(context.Background(), "upload", "bank", strings.NewReader(body), c.store)
			require.ErrorContains(t, err, "payment-7")
			require.ErrorContains(t, err, tc.invalid)
			require.Zero(t, n)
			require.Empty(t, c.txns)
		})
	}
}

func TestProcessCSVMoreErrorsThanWorkers(t *testing.T) {
	for _, tc := range []struct{ name, row, message string }{
		{"worker", "bad,10,2026-12-01T10:00:00Z,NGN,,pay\n", "required field 'reference'"},
		{"reader", "too,few,fields\n", "error reading row"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &collector{}
			body := csvHeader + strings.Repeat(tc.row, 100) + "ok,0,2026-12-01T10:00:00Z,NGN,r1,pay\n"
			done := make(chan struct{})
			var n int
			var err error
			go func() {
				defer close(done)
				n, err = ProcessCSV(context.Background(), "upload", "bank", strings.NewReader(body), c.store)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("CSV upload blocked while reporting row errors")
			}
			require.ErrorContains(t, err, "100 errors")
			require.Equal(t, 20, strings.Count(err.Error(), tc.message))
			require.Equal(t, 1, n)
			require.Len(t, c.txns, 1)
			require.Equal(t, "ok", c.txns[0].ID)
			require.Zero(t, c.txns[0].Amount)
		})
	}
}

func TestProcessCSVCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &collector{}
	n, err := ProcessCSV(ctx, "upload", "bank", strings.NewReader(smallCSV), c.store)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
	require.Empty(t, c.txns)
}
