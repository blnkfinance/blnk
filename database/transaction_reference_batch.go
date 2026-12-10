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

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// TransactionIDsByReference returns the id of the transaction recorded under
// each of the given references, in one query. A reference with no
// transaction is absent from the result. The reference index is unique, so a
// reference maps to at most one transaction.
func (d Datasource) TransactionIDsByReference(ctx context.Context, references []string) (map[string]string, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetTransactionIDsByReference")
	defer span.End()
	span.SetAttributes(attribute.Int("batch.size", len(references)))

	ids := make(map[string]string, len(references))
	if len(references) == 0 {
		return ids, nil
	}
	rows, err := d.Conn.QueryContext(ctx, `SELECT reference, transaction_id FROM blnk.transactions WHERE reference = ANY($1)`, pq.Array(references))
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve transaction", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var reference, id string
		if err := rows.Scan(&reference, &id); err != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve transaction", err)
		}
		ids[reference] = id
	}
	if err := rows.Err(); err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve transaction", err)
	}
	return ids, nil
}
