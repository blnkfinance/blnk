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

package database

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func testLinks(n int) []chainLink {
	links := make([]chainLink, n)
	for i := range links {
		links[i] = chainLink{id: int64(100 + i), seq: int64(i + 1), prevHash: "p", hash: "h"}
	}
	return links
}

func TestWriteChainLinksInTx_OneUpdatePerChunk(t *testing.T) {
	old := chainLinkUpdateChunkSize
	chainLinkUpdateChunkSize = 2
	defer func() { chainLinkUpdateChunkSize = old }()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	mock.ExpectBegin()
	for _, n := range []int64{2, 2, 1} {
		mock.ExpectExec("UPDATE blnk.transactions AS t").WillReturnResult(sqlmock.NewResult(0, n))
	}
	tx, err := db.Begin()
	require.NoError(t, err)
	require.NoError(t, writeChainLinksInTx(context.Background(), tx, testLinks(5)))
	require.NoError(t, mock.ExpectationsWereMet(), "five links in chunks of two must take three statements")
}

func TestWriteChainLinksInTx_MissingRowFailsTheBatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	mock.ExpectBegin()
	mock.ExpectExec("UPDATE blnk.transactions AS t").WillReturnResult(sqlmock.NewResult(0, 2))
	tx, err := db.Begin()
	require.NoError(t, err)
	err = writeChainLinksInTx(context.Background(), tx, testLinks(3))
	require.ErrorContains(t, err, "updated 2 of 3 rows")
}

func TestWriteChainLinksInTx_EmptyBatchWritesNothing(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	require.NoError(t, writeChainLinksInTx(context.Background(), tx, nil))
	require.NoError(t, mock.ExpectationsWereMet())
}
