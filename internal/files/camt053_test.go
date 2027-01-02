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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type goldenTxn struct {
	ID          string  `json:"id"`
	Amount      float64 `json:"amount"`
	Reference   string  `json:"reference"`
	Currency    string  `json:"currency"`
	Description string  `json:"description"`
	Date        string  `json:"date"`
}

func assertGolden(t *testing.T, fixture string) ([]model.ExternalTransaction, Camt053Summary) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", fixture+".xml"))
	require.NoError(t, err)
	txns, summary, err := ParseCamt053(strings.NewReader(string(data)), "bank-statement")
	require.NoError(t, err)

	got := make([]goldenTxn, len(txns))
	for i, txn := range txns {
		assert.Equal(t, "bank-statement", txn.Source)
		got[i] = goldenTxn{txn.ID, txn.Amount, txn.Reference, txn.Currency, txn.Description,
			txn.Date.UTC().Format(time.RFC3339)}
	}
	encoded, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	encoded = append(encoded, '\n')

	goldenPath := filepath.Join("testdata", fixture+".golden.json")
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		require.NoError(t, os.WriteFile(goldenPath, encoded, 0o644))
	}
	want, err := os.ReadFile(goldenPath)
	require.NoError(t, err, "golden file missing; regenerate with UPDATE_GOLDEN=1")
	assert.JSONEq(t, string(want), string(encoded))
	return txns, summary
}

func TestParseCamt053_001_02_Golden(t *testing.T) {
	txns, summary := assertGolden(t, "camt053_001_02")
	assert.Equal(t, "camt.053.001.02", summary.Version)
	assert.Equal(t, []string{"DE89370400440532013000"}, summary.Accounts)
	assert.Equal(t, 1, summary.Statements)
	assert.Equal(t, 3, summary.Entries, "pending entry is not a booked entry")
	assert.Equal(t, 4, summary.Transactions, "batch of two flattens to two rows")
	assert.Equal(t, 1, summary.Reversals)
	assert.Equal(t, 1, summary.NonBookedSkipped)
	assert.Equal(t, 1, summary.BalancesValidated)
	require.Len(t, txns, 4)
	// Reversal of a credit: DBIT + RvslInd must stay negative, not flip.
	assert.Equal(t, -40.0, txns[3].Amount)
	assert.Equal(t, "REV001", txns[3].Reference)
	// Batched details keep their own references and amounts.
	assert.Equal(t, -120.0, txns[1].Amount)
	assert.Equal(t, "INV-1", txns[1].Reference)
	assert.Equal(t, -180.0, txns[2].Amount)
	assert.NotEqual(t, txns[1].ID, txns[2].ID)
}

func TestParseCamt053_001_08_Golden(t *testing.T) {
	txns, summary := assertGolden(t, "camt053_001_08")
	assert.Equal(t, "camt.053.001.08", summary.Version)
	assert.Equal(t, []string{"US-ACCOUNT-123"}, summary.Accounts)
	assert.Equal(t, 1, summary.BalancesValidated, "overdrawn opening balance validates")
	require.Len(t, txns, 2)
	// NOTPROVIDED end-to-end id falls through to the transaction id.
	assert.Equal(t, "TX-USD-1", txns[0].Reference)
	assert.Equal(t, 2000.0, txns[0].Amount)
	assert.Equal(t, -19.99, txns[1].Amount)
}

func camtDoc(namespace, stmtBody string) string {
	ns := ""
	if namespace != "" {
		ns = fmt.Sprintf(` xmlns="urn:iso:std:iso:20022:tech:xsd:%s"`, namespace)
	}
	return `<?xml version="1.0" encoding="UTF-8"?><Document` + ns +
		`><BkToCstmrStmt><GrpHdr><MsgId>M1</MsgId></GrpHdr>` + stmtBody +
		`</BkToCstmrStmt></Document>`
}

func camtStmt(entries string) string {
	return `<Stmt><Id>S1</Id><Acct><Id><IBAN>DE89370400440532013000</IBAN></Id><Ccy>EUR</Ccy></Acct>` +
		entries + `</Stmt>`
}

func camtEntryXML(amount, indicator, ref string) string {
	return `<Ntry><Amt Ccy="EUR">` + amount + `</Amt><CdtDbtInd>` + indicator +
		`</CdtDbtInd><Sts>BOOK</Sts><BookgDt><Dt>2026-01-10</Dt></BookgDt>` +
		`<AcctSvcrRef>` + ref + `</AcctSvcrRef></Ntry>`
}

func TestParseCamt053_XXERejected(t *testing.T) {
	cases := map[string]string{
		"external entity": `<?xml version="1.0"?><!DOCTYPE Document [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>` +
			`<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.02"><BkToCstmrStmt>&xxe;</BkToCstmrStmt></Document>`,
		"entity expansion": `<?xml version="1.0"?><!DOCTYPE Document [<!ENTITY a "xxxxxxxxxx"><!ENTITY b "&a;&a;&a;&a;">]>` +
			`<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.02"><BkToCstmrStmt>&b;</BkToCstmrStmt></Document>`,
		"plain doctype": `<?xml version="1.0"?><!DOCTYPE Document>` +
			`<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.02"><BkToCstmrStmt/></Document>`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := ParseCamt053(strings.NewReader(doc), "src")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "DOCTYPE")
		})
	}
	// An undefined entity without a DOCTYPE is a strict decoding error,
	// never silently expanded.
	_, _, err := ParseCamt053(strings.NewReader(
		camtDoc("camt.053.001.02", camtStmt(camtEntryXML("1.00", "CRDT", "&undefined;")))), "src")
	require.Error(t, err)
}

func TestParseCamt053_RejectsWrongDocument(t *testing.T) {
	_, _, err := ParseCamt053(strings.NewReader(camtDoc("camt.052.001.02", camtStmt(""))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported namespace")

	_, _, err = ParseCamt053(strings.NewReader(`<Invoice/>`), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected Document")

	_, _, err = ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02", "")), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no Stmt")
}

func TestParseCamt053_NoNamespaceAccepted(t *testing.T) {
	txns, summary, err := ParseCamt053(strings.NewReader(
		camtDoc("", camtStmt(camtEntryXML("10.00", "CRDT", "R1")))), "src")
	require.NoError(t, err)
	assert.Empty(t, summary.Version)
	require.Len(t, txns, 1)
	assert.Equal(t, 10.0, txns[0].Amount)
}

func TestParseCamt053_BalanceMismatchRejectedAndNothingStored(t *testing.T) {
	stmt := `<Stmt><Id>S1</Id><Acct><Id><IBAN>DE89370400440532013000</IBAN></Id><Ccy>EUR</Ccy></Acct>` +
		`<Bal><Tp><CdOrPrtry><Cd>OPBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">100.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-01-01</Dt></Dt></Bal>` +
		`<Bal><Tp><CdOrPrtry><Cd>CLBD</Cd></CdOrPrtry></Tp><Amt Ccy="EUR">999.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Dt><Dt>2026-01-31</Dt></Dt></Bal>` +
		camtEntryXML("10.00", "CRDT", "R1") + `</Stmt>`
	doc := camtDoc("camt.053.001.02", stmt)

	_, _, err := ParseCamt053(strings.NewReader(doc), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "balance validation failed")

	c := &collector{}
	n, err := ProcessCamt053(context.Background(), "up", "src", strings.NewReader(doc), c.store)
	require.Error(t, err)
	assert.Zero(t, n)
	assert.Empty(t, c.txns, "validation happens before any row is stored")
}

func TestParseCamt053_BatchValidation(t *testing.T) {
	batch := func(nbOfTxs, total, detailAmounts string) string {
		return `<Ntry><Amt Ccy="EUR">300.00</Amt><CdtDbtInd>DBIT</CdtDbtInd><Sts>BOOK</Sts>` +
			`<BookgDt><Dt>2026-01-10</Dt></BookgDt><AcctSvcrRef>B1</AcctSvcrRef><NtryDtls>` +
			`<Btch><NbOfTxs>` + nbOfTxs + `</NbOfTxs><TtlAmt Ccy="EUR">` + total + `</TtlAmt></Btch>` +
			detailAmounts + `</NtryDtls></Ntry>`
	}
	detail := func(ref, amount, ccy string) string {
		return `<TxDtls><Refs><EndToEndId>` + ref + `</EndToEndId></Refs>` +
			`<AmtDtls><TxAmt><Amt Ccy="` + ccy + `">` + amount + `</Amt></TxAmt></AmtDtls></TxDtls>`
	}

	_, _, err := ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(batch("3", "300.00", detail("A", "120.00", "EUR")+detail("B", "180.00", "EUR"))))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "declares 3")

	_, _, err = ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(batch("2", "301.00", detail("A", "120.00", "EUR")+detail("B", "180.00", "EUR"))))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "batch total")

	_, _, err = ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(batch("2", "300.00", detail("A", "120.00", "EUR")+detail("B", "170.00", "EUR"))))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sum to")

	// A detail denominated only in a foreign currency cannot be flattened
	// against the booked entry amount.
	_, _, err = ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(batch("2", "300.00", detail("A", "120.00", "EUR")+detail("B", "180.00", "USD"))))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no amount in entry currency")
}

func TestParseCamt053_SingleDetailKeepsBookedNetAmount(t *testing.T) {
	// TxAmt is gross (100), the booked entry is net of a 1.00 charge.
	entry := `<Ntry><Amt Ccy="EUR">99.00</Amt><CdtDbtInd>DBIT</CdtDbtInd><Sts>BOOK</Sts>` +
		`<BookgDt><Dt>2026-01-10</Dt></BookgDt><AcctSvcrRef>N1</AcctSvcrRef><NtryDtls><TxDtls>` +
		`<Refs><EndToEndId>PAY-1</EndToEndId></Refs>` +
		`<AmtDtls><TxAmt><Amt Ccy="EUR">100.00</Amt></TxAmt></AmtDtls>` +
		`</TxDtls></NtryDtls></Ntry>`
	txns, _, err := ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02", camtStmt(entry))), "src")
	require.NoError(t, err)
	require.Len(t, txns, 1)
	assert.Equal(t, -99.0, txns[0].Amount)
	assert.Equal(t, "PAY-1", txns[0].Reference)
}

func TestParseCamt053_DedupeOverlappingStatements(t *testing.T) {
	// The same statement page delivered twice in one file (or an overlap
	// between two statements) imports each bank reference once.
	stmt := camtStmt(camtEntryXML("10.00", "CRDT", "R1") + camtEntryXML("5.00", "DBIT", "R2"))
	txns, summary, err := ParseCamt053(strings.NewReader(
		camtDoc("camt.053.001.02", stmt+stmt)), "src")
	require.NoError(t, err)
	assert.Len(t, txns, 2)
	assert.Equal(t, 2, summary.DuplicatesSkipped)

	// Same bank reference, different money: a conflict, not a duplicate.
	conflicting := camtStmt(camtEntryXML("11.00", "CRDT", "R1"))
	_, _, err = ParseCamt053(strings.NewReader(
		camtDoc("camt.053.001.02", stmt+conflicting)), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "conflicting")
}

func TestParseCamt053_WeakReferenceEntriesAreNotCollapsed(t *testing.T) {
	// Two identical debits with no bank reference are two payments, not a
	// duplicate; their IDs differ by occurrence but are stable across a
	// re-parse of the same file (so a re-upload de-duplicates in the DB).
	entry := `<Ntry><Amt Ccy="EUR">9.99</Amt><CdtDbtInd>DBIT</CdtDbtInd><Sts>BOOK</Sts>` +
		`<BookgDt><Dt>2026-01-10</Dt></BookgDt><AddtlNtryInf>Card payment</AddtlNtryInf></Ntry>`
	doc := camtDoc("camt.053.001.02", camtStmt(entry+entry))

	first, _, err := ParseCamt053(strings.NewReader(doc), "src")
	require.NoError(t, err)
	require.Len(t, first, 2)
	assert.NotEqual(t, first[0].ID, first[1].ID)

	second, _, err := ParseCamt053(strings.NewReader(doc), "other-source-label")
	require.NoError(t, err)
	assert.Equal(t, first[0].ID, second[0].ID, "IDs must not depend on the source label")
	assert.Equal(t, first[1].ID, second[1].ID)
}

func TestProcessCamt053_SkipsAlreadyImportedRows(t *testing.T) {
	doc := camtDoc("camt.053.001.02", camtStmt(
		camtEntryXML("10.00", "CRDT", "R1")+camtEntryXML("5.00", "DBIT", "R2")))
	calls := 0
	store := func(_ context.Context, _ string, txn model.ExternalTransaction) error {
		calls++
		if txn.Reference == "R1" {
			return fmt.Errorf("%w: %s", model.ErrDuplicateExternalTransaction, txn.ID)
		}
		return nil
	}
	n, err := ProcessCamt053(context.Background(), "up", "src", strings.NewReader(doc), store)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "only the new row counts")
	assert.Equal(t, 2, calls)
}

func TestParseCamt053_Encodings(t *testing.T) {
	entry := `<Ntry><Amt Ccy="EUR">10.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Sts>BOOK</Sts>` +
		`<BookgDt><Dt>2026-01-10</Dt></BookgDt><AcctSvcrRef>R1</AcctSvcrRef>` +
		`<AddtlNtryInf>Überweisung</AddtlNtryInf></Ntry>`

	latin1 := strings.Replace(camtDoc("camt.053.001.02", camtStmt(entry)),
		`encoding="UTF-8"`, `encoding="ISO-8859-1"`, 1)
	latin1 = strings.Replace(latin1, "Ü", "\xdc", 1)
	txns, _, err := ParseCamt053(strings.NewReader(latin1), "src")
	require.NoError(t, err)
	require.Len(t, txns, 1)
	assert.Equal(t, "Überweisung", txns[0].Description)

	utf16Doc := strings.Replace(camtDoc("camt.053.001.02", camtStmt(entry)), `encoding="UTF-8"`, `encoding="UTF-16"`, 1)
	encoded := []byte{0xFF, 0xFE}
	for _, unit := range utf16.Encode([]rune(utf16Doc)) {
		encoded = append(encoded, byte(unit), byte(unit>>8))
	}
	txns, _, err = ParseCamt053(strings.NewReader(string(encoded)), "src")
	require.NoError(t, err)
	require.Len(t, txns, 1)
	assert.Equal(t, "Überweisung", txns[0].Description)
}

func TestParseCamt053_InvalidFields(t *testing.T) {
	_, _, err := ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(camtEntryXML("-10.00", "CRDT", "R1")))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsigned")

	_, _, err = ParseCamt053(strings.NewReader(camtDoc("camt.053.001.02",
		camtStmt(camtEntryXML("10.00", "XXXX", "R1")))), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CdtDbtInd")
}

func TestDetectFileType_Camt053(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "camt053_001_02.xml"))
	require.NoError(t, err)
	for _, name := range []string{"statement.xml", "statement.txt", "statement.csv", "statement", "camt053.camt"} {
		got, err := DetectFileType(data, name)
		require.NoError(t, err)
		assert.Equal(t, Camt053FileType, got, "filename %q", name)
	}
	got, err := AnalyzeTextContent(data)
	require.NoError(t, err)
	assert.Equal(t, Camt053FileType, got)
	assert.Equal(t, Camt053FileType, DetectByExtension("statement.camt053"))
}

func TestParseCamt053_TrailingContentRejected(t *testing.T) {
	doc := camtDoc("camt.053.001.02", camtStmt(camtEntryXML("10.00", "CRDT", "R1")))
	_, _, err := ParseCamt053(strings.NewReader(doc+doc), "src")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "after BkToCstmrStmt")
}
