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

package blnk

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const camt053UploadFixture = `<?xml version="1.0" encoding="UTF-8"?>
<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.02">
  <BkToCstmrStmt>
    <GrpHdr><MsgId>MSG-1</MsgId></GrpHdr>
    <Stmt>
      <Id>STMT-1</Id>
      <Acct><Id><IBAN>DE89370400440532013000</IBAN></Id><Ccy>EUR</Ccy></Acct>
      <Bal><Tp><CdOrPrtry><Cd>OPBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">100.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-01-01</Dt></Dt></Bal>
      <Bal><Tp><CdOrPrtry><Cd>CLBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">24.50</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-01-31</Dt></Dt></Bal>
      <Ntry>
        <Amt Ccy="EUR">75.50</Amt><CdtDbtInd>DBIT</CdtDbtInd><Sts>BOOK</Sts>
        <BookgDt><Dt>2026-01-10</Dt></BookgDt><AcctSvcrRef>BANK-75</AcctSvcrRef>
        <NtryDtls><TxDtls><Refs><EndToEndId>PAY-RENT</EndToEndId></Refs>
        <AddtlTxInf>Office rent</AddtlTxInf></TxDtls></NtryDtls>
      </Ntry>
    </Stmt>
  </BkToCstmrStmt>
</Document>`

// A camt.053 upload lands as signed external transactions under the upload
// ID, ready for StartReconciliation with the existing matching rules —
// including when the file is misnamed, because detection sniffs content.
func TestRecon_UploadExternalData_Camt053(t *testing.T) {
	storeReconEngineConfig()
	for _, filename := range []string{"statement.xml", "statement.csv", "download"} {
		t.Run(filename, func(t *testing.T) {
			mockDS := new(mocks.MockDataSource)
			b := &Blnk{datasource: mockDS}
			var mu sync.Mutex
			var stored []model.ExternalTransaction
			mockDS.On("RecordExternalTransaction", mock.Anything, mock.AnythingOfType("*model.ExternalTransaction"), mock.AnythingOfType("string")).
				Run(func(args mock.Arguments) {
					mu.Lock()
					defer mu.Unlock()
					stored = append(stored, *args.Get(1).(*model.ExternalTransaction))
				}).Return(nil)

			uploadID, count, err := b.UploadExternalData(context.Background(), "bank-one",
				strings.NewReader(camt053UploadFixture), filename)
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(uploadID, "upload_"))
			assert.Equal(t, 1, count)
			require.Len(t, stored, 1)
			assert.Equal(t, -75.50, stored[0].Amount)
			assert.Equal(t, "PAY-RENT", stored[0].Reference)
			assert.Equal(t, "EUR", stored[0].Currency)
			assert.Equal(t, "bank-one", stored[0].Source)
			assert.True(t, strings.HasPrefix(stored[0].ID, "camt053_"))

			// The imported row matches an internal debit under amount +
			// reference rules, which is the auto-reconciliation path.
			external := stored[0].ToInternalTransaction()
			internal := model.Transaction{
				TransactionID: "int-1", Amount: -75.50, Reference: "PAY-RENT",
				Currency: "EUR", Description: "Office rent",
				CreatedAt: time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC),
			}
			rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
				{Field: "amount", Operator: "equals"},
				{Field: "reference", Operator: "equals"},
				{Field: "currency", Operator: "equals"},
			}}}
			assert.True(t, b.matchesRules(external, internal, rules))
		})
	}
}

// Re-uploading the same statement: rows already imported are skipped by the
// store and do not count, instead of failing the upload.
func TestRecon_UploadExternalData_Camt053ReuploadSkipsDuplicates(t *testing.T) {
	storeReconEngineConfig()
	mockDS := new(mocks.MockDataSource)
	b := &Blnk{datasource: mockDS}
	mockDS.On("RecordExternalTransaction", mock.Anything, mock.Anything, mock.Anything).
		Return(fmt.Errorf("%w: camt053_x", model.ErrDuplicateExternalTransaction))

	uploadID, count, err := b.UploadExternalData(context.Background(), "bank-one",
		strings.NewReader(camt053UploadFixture), "statement.xml")
	require.NoError(t, err)
	assert.NotEmpty(t, uploadID)
	assert.Zero(t, count)
}

// The golden .02 fixture uploads end-to-end through the same path.
func TestRecon_UploadExternalData_Camt053GoldenFixture(t *testing.T) {
	storeReconEngineConfig()
	data, err := os.ReadFile(filepath.Join("internal", "files", "testdata", "camt053_001_02.xml"))
	require.NoError(t, err)
	mockDS := new(mocks.MockDataSource)
	b := &Blnk{datasource: mockDS}
	mockDS.On("RecordExternalTransaction", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	_, count, err := b.UploadExternalData(context.Background(), "bank-one",
		strings.NewReader(string(data)), "camt053_001_02.xml")
	require.NoError(t, err)
	assert.Equal(t, 4, count)
}
