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
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/blnkfinance/blnk/model"
	"github.com/shopspring/decimal"
	"github.com/sirupsen/logrus"
)

// Camt053FileType is the internal file-type identifier returned by upload
// format detection for ISO 20022 camt.053 bank-to-customer statements.
const Camt053FileType = "application/vnd.iso20022.camt.053+xml"

// Supported camt.053 message versions. The element subset this parser reads
// is identical in both; .08 differs mainly in entry status being a choice
// (Sts/Cd) and transaction details carrying their own Amt/CdtDbtInd.
const (
	camt053Namespace02 = "urn:iso:std:iso:20022:tech:xsd:camt.053.001.02"
	camt053Namespace08 = "urn:iso:std:iso:20022:tech:xsd:camt.053.001.08"
)

const (
	// A statement is validated in full before any row is stored, so the
	// flattened transactions are held in memory. These caps keep a hostile
	// or corrupt upload from exhausting memory; they sit far above real
	// daily statements.
	maxCamt053Bytes        = 256 << 20 // matches the default upload size cap
	maxCamt053Transactions = 500_000
	maxCamt053Description  = 4_000
	maxCamt053Reference    = 255 // external_transactions.reference is VARCHAR(255)
)

// Camt053Summary reports what a parsed statement contained, including the
// rows that were deliberately not imported.
type Camt053Summary struct {
	Version           string   // "camt.053.001.02", "camt.053.001.08", or "" if the document had no namespace
	Accounts          []string // account identifiers, in statement order, de-duplicated
	Statements        int
	Entries           int // booked entries seen (before batch flattening)
	Transactions      int // flattened transactions returned
	Reversals         int // booked entries flagged RvslInd
	DuplicatesSkipped int // identical strong-reference rows repeated inside the file
	NonBookedSkipped  int // entries whose status is not BOOK (e.g. PDNG)
	BalancesValidated int // statements/currencies where opening + entries == closing was checked
}

// --- XML wire types -------------------------------------------------------

type camtAmount struct {
	Currency string `xml:"Ccy,attr"`
	Value    string `xml:",chardata"`
}

type camtDate struct {
	Date     string `xml:"Dt"`
	DateTime string `xml:"DtTm"`
}

type camtBalance struct {
	Type struct {
		CodeOrProprietary struct {
			Code        string `xml:"Cd"`
			Proprietary string `xml:"Prtry"`
		} `xml:"CdOrPrtry"`
	} `xml:"Tp"`
	Amount      camtAmount `xml:"Amt"`
	CreditDebit string     `xml:"CdtDbtInd"`
	Date        camtDate   `xml:"Dt"`
}

// camtEntryStatus accepts both the .02 simple code (<Sts>BOOK</Sts>) and
// the .08 choice (<Sts><Cd>BOOK</Cd></Sts>).
type camtEntryStatus struct {
	Code        string `xml:"Cd"`
	Proprietary string `xml:"Prtry"`
	Text        string `xml:",chardata"`
}

func (s camtEntryStatus) value() string {
	for _, v := range []string{s.Code, s.Text, s.Proprietary} {
		if v = strings.TrimSpace(v); v != "" {
			return strings.ToUpper(v)
		}
	}
	return ""
}

type camtBankTransactionCode struct {
	Domain struct {
		Code   string `xml:"Cd"`
		Family struct {
			Code    string `xml:"Cd"`
			SubCode string `xml:"SubFmlyCd"`
		} `xml:"Fmly"`
	} `xml:"Domn"`
	Proprietary struct {
		Code string `xml:"Cd"`
	} `xml:"Prtry"`
}

func (c camtBankTransactionCode) value() string {
	if v := strings.TrimSpace(c.Proprietary.Code); v != "" {
		return v
	}
	parts := []string{strings.TrimSpace(c.Domain.Code), strings.TrimSpace(c.Domain.Family.Code), strings.TrimSpace(c.Domain.Family.SubCode)}
	var kept []string
	for _, p := range parts {
		if p != "" {
			kept = append(kept, p)
		}
	}
	return strings.Join(kept, "/")
}

type camtParty struct {
	Name string `xml:"Nm"`
}

type camtTransactionDetails struct {
	References struct {
		EndToEndID      string `xml:"EndToEndId"`
		TransactionID   string `xml:"TxId"`
		AccountServicer string `xml:"AcctSvcrRef"`
		UETR            string `xml:"UETR"`
		InstructionID   string `xml:"InstrId"`
	} `xml:"Refs"`
	// .08 transaction details may carry their own amount and direction.
	Amount      *camtAmount `xml:"Amt"`
	CreditDebit string      `xml:"CdtDbtInd"`
	AmountDtls  struct {
		TransactionAmount *struct {
			Amount camtAmount `xml:"Amt"`
		} `xml:"TxAmt"`
		InstructedAmount *struct {
			Amount camtAmount `xml:"Amt"`
		} `xml:"InstdAmt"`
	} `xml:"AmtDtls"`
	RelatedParties struct {
		Debtor   camtParty `xml:"Dbtr"`
		Creditor camtParty `xml:"Cdtr"`
	} `xml:"RltdPties"`
	Remittance struct {
		Unstructured []string `xml:"Ustrd"`
	} `xml:"RmtInf"`
	BankTransactionCode camtBankTransactionCode `xml:"BkTxCd"`
	AdditionalInfo      string                  `xml:"AddtlTxInf"`
}

type camtBatch struct {
	NumberOfTransactions string      `xml:"NbOfTxs"`
	TotalAmount          *camtAmount `xml:"TtlAmt"`
}

type camtEntryDetails struct {
	Batch        *camtBatch               `xml:"Btch"`
	Transactions []camtTransactionDetails `xml:"TxDtls"`
}

type camtEntry struct {
	Amount             camtAmount              `xml:"Amt"`
	CreditDebit        string                  `xml:"CdtDbtInd"`
	ReversalIndicator  string                  `xml:"RvslInd"`
	Status             camtEntryStatus         `xml:"Sts"`
	BookingDate        camtDate                `xml:"BookgDt"`
	ValueDate          camtDate                `xml:"ValDt"`
	AccountServicerRef string                  `xml:"AcctSvcrRef"`
	BankTxCode         camtBankTransactionCode `xml:"BkTxCd"`
	AdditionalInfo     string                  `xml:"AddtlNtryInf"`
	Details            []camtEntryDetails      `xml:"NtryDtls"`
}

type camtStatement struct {
	ID      string `xml:"Id"`
	Account struct {
		ID struct {
			IBAN  string `xml:"IBAN"`
			Other struct {
				ID string `xml:"Id"`
			} `xml:"Othr"`
		} `xml:"Id"`
		Currency string `xml:"Ccy"`
		Name     string `xml:"Nm"`
	} `xml:"Acct"`
	Balances []camtBalance `xml:"Bal"`
	Entries  []camtEntry   `xml:"Ntry"`
}

type camtDocument struct {
	GroupHeader struct {
		MessageID string `xml:"MsgId"`
	} `xml:"GrpHdr"`
	Statements []camtStatement `xml:"Stmt"`
}

// LooksLikeCamt053 reports whether a sniffed header looks like a camt.053
// document. Detection only routes the upload; ParseCamt053 validates the
// namespace and structure strictly.
func LooksLikeCamt053(data []byte) bool {
	s := string(bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF}))
	if !strings.Contains(s, "BkToCstmrStmt") {
		return false
	}
	return strings.Contains(s, "camt.053") || strings.Contains(s, "<Document") || strings.Contains(s, ":Document")
}

// ParseCamt053 parses an ISO 20022 camt.053.001.02 or .08 statement into
// external transactions ready for the existing reconciliation engine.
//
// Semantics:
//   - Amounts are signed by CdtDbtInd (CRDT positive, DBIT negative).
//     RvslInd does not flip the sign again: in camt.053 the indicator
//     already reflects the cash effect of the reversal booking (unlike
//     MT940 RC/RD marks).
//   - Batched entries (Btch with several TxDtls) flatten to one transaction
//     per TxDtls; the flattened signed sum must equal the entry amount.
//     A single TxDtls keeps the booked entry amount (net of charges).
//   - Only BOOK entries are imported; other statuses are counted in the
//     summary and skipped, and excluded from balance validation.
//   - Where a statement carries opening (OPBD/PRCD) and closing (CLBD)
//     booked balances for a currency, opening + booked entries must equal
//     closing exactly, or the whole file is rejected before anything is
//     stored.
//   - Transaction IDs are deterministic hashes of the account and the
//     bank's servicer/transaction reference, so re-importing the same or an
//     overlapping statement de-duplicates instead of double-counting.
//     Entries with no bank reference fall back to a content hash with an
//     occurrence ordinal, which de-duplicates a re-upload of the same file
//     but cannot reliably recognise the same entry across different files.
//
// The parser is XXE-safe: DOCTYPE declarations are rejected outright (camt
// documents never need one), Go's decoder never resolves external entities,
// and input size and transaction count are capped.
func ParseCamt053(reader io.Reader, source string) ([]model.ExternalTransaction, Camt053Summary, error) {
	var summary Camt053Summary
	doc, version, err := decodeCamt053(reader)
	if err != nil {
		return nil, summary, err
	}
	summary.Version = version
	if len(doc.Statements) == 0 {
		return nil, summary, errors.New("camt.053: document contains no Stmt elements")
	}
	summary.Statements = len(doc.Statements)

	var txns []model.ExternalTransaction
	seenStrong := make(map[string]model.ExternalTransaction)
	weakOccurrences := make(map[string]int)
	seenAccounts := make(map[string]bool)

	for si := range doc.Statements {
		stmt := &doc.Statements[si]
		accountID := camtAccountID(stmt)
		if accountID != "" && !seenAccounts[accountID] {
			seenAccounts[accountID] = true
			summary.Accounts = append(summary.Accounts, accountID)
		}
		if err := validateCamtBalances(stmt, &summary); err != nil {
			return nil, summary, err
		}
		for ei := range stmt.Entries {
			entry := &stmt.Entries[ei]
			if status := entry.Status.value(); status != "" && status != "BOOK" {
				summary.NonBookedSkipped++
				continue
			}
			summary.Entries++
			reversal, err := parseCamtBool(entry.ReversalIndicator)
			if err != nil {
				return nil, summary, fmt.Errorf("camt.053: entry %d: invalid RvslInd %q", ei+1, entry.ReversalIndicator)
			}
			if reversal {
				summary.Reversals++
			}
			flattened, err := flattenCamtEntry(stmt, entry, accountID, source, reversal)
			if err != nil {
				return nil, summary, fmt.Errorf("camt.053: statement %q entry %d: %w", stmt.ID, ei+1, err)
			}
			for _, flat := range flattened {
				if len(txns) >= maxCamt053Transactions {
					return nil, summary, fmt.Errorf("camt.053: more than %d transactions in one statement file", maxCamt053Transactions)
				}
				if flat.strong {
					if prev, ok := seenStrong[flat.txn.ID]; ok {
						if sameExternalTransaction(prev, flat.txn) {
							summary.DuplicatesSkipped++
							continue
						}
						return nil, summary, fmt.Errorf("camt.053: duplicate bank reference %q with conflicting amount, currency or reference", flat.txn.Reference)
					}
					seenStrong[flat.txn.ID] = flat.txn
				} else {
					occurrence := weakOccurrences[flat.txn.ID]
					weakOccurrences[flat.txn.ID]++
					if occurrence > 0 {
						flat.txn.ID = camtHashID(flat.txn.ID, strconv.Itoa(occurrence))
					}
				}
				txns = append(txns, flat.txn)
			}
		}
	}
	summary.Transactions = len(txns)
	return txns, summary, nil
}

// ProcessCamt053 parses and stores a camt.053 statement. The file is fully
// validated (including balances) before the first row is stored. Rows that
// were already imported by an earlier upload are skipped via
// model.ErrDuplicateExternalTransaction and do not count towards the total,
// so an overlapping statement imports only its new entries.
func ProcessCamt053(ctx context.Context, uploadID, source string, reader io.Reader, store StoreFunc) (int, error) {
	txns, summary, err := ParseCamt053(reader, source)
	if err != nil {
		return 0, err
	}
	stored, duplicates := 0, 0
	for _, txn := range txns {
		if err := ctx.Err(); err != nil {
			return stored, err
		}
		if err := store(ctx, uploadID, txn); err != nil {
			if errors.Is(err, model.ErrDuplicateExternalTransaction) {
				duplicates++
				continue
			}
			return stored, err
		}
		stored++
	}
	logrus.WithFields(logrus.Fields{
		"version": summary.Version, "statements": summary.Statements,
		"entries": summary.Entries, "stored": stored,
		"duplicates_skipped": summary.DuplicatesSkipped + duplicates,
		"non_booked_skipped": summary.NonBookedSkipped,
		"reversals":          summary.Reversals,
		"balances_validated": summary.BalancesValidated,
	}).Info("Processed camt.053 statement upload")
	return stored, nil
}

// --- decoding (XXE-safe) --------------------------------------------------

type camtLimitReader struct {
	r         io.Reader
	remaining int64
	exceeded  bool
}

func (l *camtLimitReader) Read(p []byte) (int, error) {
	if l.remaining <= 0 {
		// Probe for one more byte so an exactly-at-limit file still passes.
		var one [1]byte
		n, err := l.r.Read(one[:])
		if n > 0 {
			l.exceeded = true
			return 0, fmt.Errorf("camt.053: statement exceeds %d bytes", maxCamt053Bytes)
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

func decodeCamt053(reader io.Reader) (*camtDocument, string, error) {
	limited := &camtLimitReader{r: reader, remaining: maxCamt053Bytes}
	buffered := bufio.NewReaderSize(limited, DefaultBufferSize)
	decoded, err := camtTranscodeBOM(buffered)
	if err != nil {
		return nil, "", err
	}
	decoder := xml.NewDecoder(decoded)
	decoder.Strict = true
	decoder.CharsetReader = camtCharsetReader

	// Walk the prolog ourselves so a DOCTYPE (the XXE / entity-expansion
	// vector) is rejected before any element decoding. camt.053 documents
	// never carry one. Go's decoder also never fetches external entities,
	// and undefined entities are a strict-mode error.
	var root xml.StartElement
	for {
		tok, err := decoder.Token()
		if err != nil {
			if limited.exceeded {
				return nil, "", fmt.Errorf("camt.053: statement exceeds %d bytes", maxCamt053Bytes)
			}
			return nil, "", fmt.Errorf("camt.053: reading XML prolog: %w", err)
		}
		switch t := tok.(type) {
		case xml.Directive:
			return nil, "", errors.New("camt.053: DOCTYPE declarations are not allowed")
		case xml.StartElement:
			root = t
		case xml.ProcInst, xml.Comment, xml.CharData:
			continue
		default:
			continue
		}
		break
	}
	if root.Name.Local != "Document" {
		return nil, "", fmt.Errorf("camt.053: root element is %q, expected Document", root.Name.Local)
	}
	version := ""
	switch root.Name.Space {
	case camt053Namespace02:
		version = "camt.053.001.02"
	case camt053Namespace08:
		version = "camt.053.001.08"
	case "":
		// Some banks omit the namespace; the element names still identify
		// the message and the subset read here is version-independent.
	default:
		return nil, "", fmt.Errorf("camt.053: unsupported namespace %q (expected camt.053.001.02 or .08)", root.Name.Space)
	}

	var doc camtDocument
	// Decode the BkToCstmrStmt child; anything else under Document is not
	// a bank-to-customer statement.
	for {
		tok, err := decoder.Token()
		if err != nil {
			if limited.exceeded {
				return nil, "", fmt.Errorf("camt.053: statement exceeds %d bytes", maxCamt053Bytes)
			}
			return nil, "", fmt.Errorf("camt.053: reading Document: %w", err)
		}
		switch t := tok.(type) {
		case xml.Directive:
			return nil, "", errors.New("camt.053: DOCTYPE declarations are not allowed")
		case xml.StartElement:
			if t.Name.Local != "BkToCstmrStmt" {
				return nil, "", fmt.Errorf("camt.053: Document contains %q, expected BkToCstmrStmt", t.Name.Local)
			}
			if err := decoder.DecodeElement(&doc, &t); err != nil {
				if limited.exceeded {
					return nil, "", fmt.Errorf("camt.053: statement exceeds %d bytes", maxCamt053Bytes)
				}
				return nil, "", fmt.Errorf("camt.053: decoding statement: %w", err)
			}
			if err := rejectCamtTrailingContent(decoder); err != nil {
				return nil, "", err
			}
			return &doc, version, nil
		case xml.EndElement:
			return nil, "", errors.New("camt.053: Document contains no BkToCstmrStmt")
		}
	}
}

// rejectCamtTrailingContent ensures nothing but the closing Document tag,
// comments, processing instructions and whitespace follow BkToCstmrStmt, so
// a second document appended to a statement cannot be silently ignored.
func rejectCamtTrailingContent(decoder *xml.Decoder) error {
	for {
		tok, err := decoder.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("camt.053: reading after BkToCstmrStmt: %w", err)
		}
		switch t := tok.(type) {
		case xml.Directive:
			return errors.New("camt.053: DOCTYPE declarations are not allowed")
		case xml.StartElement:
			return fmt.Errorf("camt.053: unexpected element %q after BkToCstmrStmt", t.Name.Local)
		case xml.CharData:
			if len(bytes.TrimSpace(t)) > 0 {
				return errors.New("camt.053: unexpected text after BkToCstmrStmt")
			}
		}
	}
}

// camtTranscodeBOM strips a UTF-8 BOM and transcodes UTF-16 input (with
// BOM) to UTF-8, which encoding/xml requires.
func camtTranscodeBOM(r *bufio.Reader) (io.Reader, error) {
	head, _ := r.Peek(2)
	if len(head) == 2 && head[0] == 0xFF && head[1] == 0xFE {
		_, _ = r.Discard(2)
		return &utf16Reader{r: r, bigEndian: false}, nil
	}
	if len(head) == 2 && head[0] == 0xFE && head[1] == 0xFF {
		_, _ = r.Discard(2)
		return &utf16Reader{r: r, bigEndian: true}, nil
	}
	if bom, _ := r.Peek(3); len(bom) == 3 && bom[0] == 0xEF && bom[1] == 0xBB && bom[2] == 0xBF {
		_, _ = r.Discard(3)
	}
	return r, nil
}

type utf16Reader struct {
	r         io.Reader
	bigEndian bool
	buf       []byte
	err       error
	pending   uint16 // high surrogate awaiting its pair
	hasPend   bool
}

func (u *utf16Reader) Read(p []byte) (int, error) {
	for len(u.buf) == 0 {
		if u.err != nil {
			return 0, u.err
		}
		var pair [2]byte
		if _, err := io.ReadFull(u.r, pair[:]); err != nil {
			if err == io.ErrUnexpectedEOF {
				err = io.ErrUnexpectedEOF
			} else if err == io.EOF && u.hasPend {
				err = io.ErrUnexpectedEOF
			}
			u.err = err
			continue
		}
		var unit uint16
		if u.bigEndian {
			unit = uint16(pair[0])<<8 | uint16(pair[1])
		} else {
			unit = uint16(pair[1])<<8 | uint16(pair[0])
		}
		if u.hasPend {
			u.hasPend = false
			combined := utf16.DecodeRune(rune(u.pending), rune(unit))
			u.buf = utf8.AppendRune(u.buf, combined)
			continue
		}
		if utf16.IsSurrogate(rune(unit)) {
			u.pending, u.hasPend = unit, true
			continue
		}
		u.buf = utf8.AppendRune(u.buf, rune(unit))
	}
	n := copy(p, u.buf)
	u.buf = u.buf[n:]
	return n, nil
}

// camtCharsetReader supports the encodings European banks actually emit.
// Anything else is rejected rather than silently mis-decoded.
func camtCharsetReader(charset string, input io.Reader) (io.Reader, error) {
	switch strings.ToLower(strings.TrimSpace(charset)) {
	case "utf-8", "utf8", "us-ascii", "ascii", "":
		return input, nil
	case "utf-16", "utf-16le", "utf-16be":
		// UTF-16 input was already transcoded to UTF-8 from its BOM in
		// camtTranscodeBOM; the declaration still names the original
		// encoding, so pass the transcoded stream through.
		return input, nil
	case "iso-8859-1", "iso8859-1", "latin1":
		return &latinReader{r: input}, nil
	case "windows-1252", "cp1252":
		return &latinReader{r: input, windows1252: true}, nil
	default:
		return nil, fmt.Errorf("camt.053: unsupported XML encoding %q", charset)
	}
}

var windows1252High = map[byte]rune{
	0x80: '€', 0x82: '‚', 0x83: 'ƒ', 0x84: '„', 0x85: '…', 0x86: '†',
	0x87: '‡', 0x88: 'ˆ', 0x89: '‰', 0x8A: 'Š', 0x8B: '‹', 0x8C: 'Œ',
	0x8E: 'Ž', 0x91: '‘', 0x92: '’', 0x93: '“', 0x94: '”', 0x95: '•',
	0x96: '–', 0x97: '—', 0x98: '˜', 0x99: '™', 0x9A: 'š', 0x9B: '›',
	0x9C: 'œ', 0x9E: 'ž', 0x9F: 'Ÿ',
}

type latinReader struct {
	r           io.Reader
	windows1252 bool
	buf         []byte
	err         error
}

func (l *latinReader) Read(p []byte) (int, error) {
	for len(l.buf) == 0 {
		if l.err != nil {
			return 0, l.err
		}
		var chunk [4096]byte
		n, err := l.r.Read(chunk[:])
		for _, b := range chunk[:n] {
			r := rune(b)
			if l.windows1252 {
				if mapped, ok := windows1252High[b]; ok {
					r = mapped
				}
			}
			l.buf = utf8.AppendRune(l.buf, r)
		}
		if err != nil {
			l.err = err
		}
	}
	n := copy(p, l.buf)
	l.buf = l.buf[n:]
	return n, nil
}

// --- flattening -----------------------------------------------------------

type flatCamtTransaction struct {
	txn    model.ExternalTransaction
	strong bool // ID is anchored in a bank reference, not just content
}

func flattenCamtEntry(stmt *camtStatement, entry *camtEntry, accountID, source string, reversal bool) ([]flatCamtTransaction, error) {
	entryAmount, entryCurrency, err := parseCamtAmount(entry.Amount, stmt.Account.Currency)
	if err != nil {
		return nil, err
	}
	entrySign, err := camtSign(entry.CreditDebit)
	if err != nil {
		return nil, err
	}
	date, err := camtEntryDate(entry)
	if err != nil {
		return nil, err
	}

	var details []camtTransactionDetails
	for _, d := range entry.Details {
		if d.Batch != nil {
			if err := validateCamtBatch(d.Batch, len(d.Transactions), entryAmount, entryCurrency, stmt.Account.Currency); err != nil {
				return nil, err
			}
		}
		details = append(details, d.Transactions...)
	}

	if len(details) == 0 {
		txn, err := buildCamtTransaction(accountID, source, date, entrySign.Mul(entryAmount), entryCurrency,
			"", "", strings.TrimSpace(entry.AccountServicerRef), "", "",
			camtEntryDescription(entry), "", reversal, 0, false)
		if err != nil {
			return nil, err
		}
		return []flatCamtTransaction{txn}, nil
	}

	flattened := make([]flatCamtTransaction, 0, len(details))
	signedSum := decimal.Zero
	for i := range details {
		tx := &details[i]
		sign := entrySign
		if strings.TrimSpace(tx.CreditDebit) != "" {
			if sign, err = camtSign(tx.CreditDebit); err != nil {
				return nil, err
			}
		}
		amount := entryAmount
		if len(details) > 1 {
			amount, err = camtDetailAmount(tx, entryCurrency, stmt.Account.Currency)
			if err != nil {
				return nil, fmt.Errorf("transaction detail %d: %w", i+1, err)
			}
		}
		// A single detail keeps the booked entry amount: TxAmt may be gross
		// of charges that the entry amount already nets off, and the booked
		// amount is what moved the balance and must reconcile.
		signed := sign.Mul(amount)
		signedSum = signedSum.Add(signed)
		flat, err := buildCamtTransaction(accountID, source, date, signed, entryCurrency,
			strings.TrimSpace(tx.References.EndToEndID),
			strings.TrimSpace(tx.References.TransactionID),
			firstNonEmpty(strings.TrimSpace(tx.References.AccountServicer), strings.TrimSpace(entry.AccountServicerRef)),
			strings.TrimSpace(tx.References.UETR),
			strings.TrimSpace(tx.References.InstructionID),
			camtDetailDescription(tx, entry, sign),
			camtCounterparty(tx, sign), reversal, i, len(details) > 1 && strings.TrimSpace(tx.References.AccountServicer) == "")
		if err != nil {
			return nil, err
		}
		flattened = append(flattened, flat)
	}
	if len(details) > 1 && !signedSum.Equal(entrySign.Mul(entryAmount)) {
		return nil, fmt.Errorf("batched transaction details sum to %s %s but the entry amount is %s %s",
			signedSum.String(), entryCurrency, entrySign.Mul(entryAmount).String(), entryCurrency)
	}
	return flattened, nil
}

func validateCamtBatch(batch *camtBatch, detailCount int, entryAmount decimal.Decimal, entryCurrency, accountCurrency string) error {
	if v := strings.TrimSpace(batch.NumberOfTransactions); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid batch NbOfTxs %q", v)
		}
		if n != detailCount {
			return fmt.Errorf("batch declares %d transactions but contains %d transaction details", n, detailCount)
		}
	}
	if batch.TotalAmount != nil {
		total, currency, err := parseCamtAmount(*batch.TotalAmount, accountCurrency)
		if err != nil {
			return err
		}
		if currency != entryCurrency || !total.Equal(entryAmount) {
			return fmt.Errorf("batch total %s %s does not equal entry amount %s %s", total.String(), currency, entryAmount.String(), entryCurrency)
		}
	}
	return nil
}

// camtDetailAmount picks the detail amount denominated in the entry
// (account) currency. An instructed amount in another currency describes
// the FX leg and cannot be reconciled against the booked movement.
func camtDetailAmount(tx *camtTransactionDetails, entryCurrency, accountCurrency string) (decimal.Decimal, error) {
	var candidates []camtAmount
	if tx.Amount != nil {
		candidates = append(candidates, *tx.Amount)
	}
	if tx.AmountDtls.TransactionAmount != nil {
		candidates = append(candidates, tx.AmountDtls.TransactionAmount.Amount)
	}
	if tx.AmountDtls.InstructedAmount != nil {
		candidates = append(candidates, tx.AmountDtls.InstructedAmount.Amount)
	}
	for _, candidate := range candidates {
		amount, currency, err := parseCamtAmount(candidate, accountCurrency)
		if err != nil {
			return decimal.Zero, err
		}
		if currency == entryCurrency {
			return amount, nil
		}
	}
	if len(candidates) == 0 {
		return decimal.Zero, errors.New("batched transaction detail has no amount")
	}
	return decimal.Zero, fmt.Errorf("batched transaction detail has no amount in entry currency %s", entryCurrency)
}

func buildCamtTransaction(accountID, source string, date time.Time, signedAmount decimal.Decimal, currency,
	endToEndID, transactionID, servicerRef, uetr, instructionID, description, counterparty string,
	reversal bool, detailIndex int, servicerRefIsEntryLevel bool) (flatCamtTransaction, error) {

	reference := ""
	for _, candidate := range []string{endToEndID, transactionID, servicerRef, uetr, instructionID} {
		if candidate != "" && !strings.EqualFold(candidate, "NOTPROVIDED") {
			reference = candidate
			break
		}
	}

	// Identity: prefer a bank-assigned reference that is unique per booked
	// transaction. The servicer reference may be entry-level for a batch,
	// in which case the detail ordinal disambiguates within the batch.
	strongRef, strongKind := "", ""
	switch {
	case servicerRef != "":
		strongRef, strongKind = servicerRef, "acctsvcr"
	case transactionID != "":
		strongRef, strongKind = transactionID, "txid"
	case uetr != "":
		strongRef, strongKind = uetr, "uetr"
	}

	flat := flatCamtTransaction{}
	if strongRef != "" {
		parts := []string{"camt053", accountID, strongKind, strongRef}
		if servicerRefIsEntryLevel {
			// The reference identifies the batch, not this detail.
			parts = append(parts, strconv.Itoa(detailIndex))
		}
		flat.txn.ID = camtHashID(parts...)
		flat.strong = true
	} else {
		flat.txn.ID = camtHashID("camt053-weak", accountID, date.UTC().Format(time.RFC3339),
			signedAmount.String(), currency, reference, description, counterparty,
			strconv.FormatBool(reversal))
	}
	if reference == "" {
		reference = flat.txn.ID
	}
	amountFloat, _ := signedAmount.Float64()
	if math.IsInf(amountFloat, 0) || (amountFloat == 0 && !signedAmount.IsZero()) {
		return flatCamtTransaction{}, fmt.Errorf("amount %s %s cannot be represented", signedAmount.String(), currency)
	}
	flat.txn.Amount = amountFloat
	flat.txn.Reference = truncateRunes(reference, maxCamt053Reference)
	flat.txn.Currency = currency
	flat.txn.Description = truncateRunes(description, maxCamt053Description)
	flat.txn.Date = date
	flat.txn.Source = source
	return flat, nil
}

func camtHashID(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return "camt053_" + hex.EncodeToString(sum[:16])
}

func sameExternalTransaction(a, b model.ExternalTransaction) bool {
	return a.Amount == b.Amount && a.Currency == b.Currency &&
		a.Reference == b.Reference && a.Date.Equal(b.Date)
}

// --- balances -------------------------------------------------------------

func validateCamtBalances(stmt *camtStatement, summary *Camt053Summary) error {
	type pair struct{ opening, previousClosing, closing *decimal.Decimal }
	byCurrency := make(map[string]*pair)
	get := func(currency string) *pair {
		if byCurrency[currency] == nil {
			byCurrency[currency] = &pair{}
		}
		return byCurrency[currency]
	}
	for _, bal := range stmt.Balances {
		code := strings.ToUpper(strings.TrimSpace(bal.Type.CodeOrProprietary.Code))
		if code != "OPBD" && code != "PRCD" && code != "CLBD" {
			continue // available/interim balances do not bound booked entries
		}
		amount, currency, err := parseCamtAmount(bal.Amount, stmt.Account.Currency)
		if err != nil {
			return fmt.Errorf("camt.053: statement %q balance %s: %w", stmt.ID, code, err)
		}
		sign, err := camtSign(bal.CreditDebit)
		if err != nil {
			return fmt.Errorf("camt.053: statement %q balance %s: %w", stmt.ID, code, err)
		}
		signed := sign.Mul(amount)
		slot := &get(currency).opening
		switch code {
		case "PRCD":
			slot = &get(currency).previousClosing
		case "CLBD":
			slot = &get(currency).closing
		}
		if *slot != nil && !(*slot).Equal(signed) {
			return fmt.Errorf("camt.053: statement %q has conflicting %s balances for %s: %s and %s",
				stmt.ID, code, currency, (*slot).String(), signed.String())
		}
		*slot = &signed
	}

	entrySums := make(map[string]decimal.Decimal)
	for i := range stmt.Entries {
		entry := &stmt.Entries[i]
		if status := entry.Status.value(); status != "" && status != "BOOK" {
			continue
		}
		amount, currency, err := parseCamtAmount(entry.Amount, stmt.Account.Currency)
		if err != nil {
			return fmt.Errorf("camt.053: statement %q entry %d: %w", stmt.ID, i+1, err)
		}
		sign, err := camtSign(entry.CreditDebit)
		if err != nil {
			return fmt.Errorf("camt.053: statement %q entry %d: %w", stmt.ID, i+1, err)
		}
		entrySums[currency] = entrySums[currency].Add(sign.Mul(amount))
	}

	for currency, balances := range byCurrency {
		opening := balances.opening
		if opening == nil {
			opening = balances.previousClosing
		}
		if opening == nil || balances.closing == nil {
			continue
		}
		expected := opening.Add(entrySums[currency])
		if !expected.Equal(*balances.closing) {
			return fmt.Errorf("camt.053: statement %q balance validation failed for %s: opening %s + booked entries %s = %s, but closing balance is %s",
				stmt.ID, currency, opening.String(), entrySums[currency].String(),
				expected.String(), balances.closing.String())
		}
		summary.BalancesValidated++
	}
	return nil
}

// --- field helpers --------------------------------------------------------

func camtAccountID(stmt *camtStatement) string {
	if iban := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(stmt.Account.ID.IBAN), " ", "")); iban != "" {
		return iban
	}
	if other := strings.TrimSpace(stmt.Account.ID.Other.ID); other != "" {
		return other
	}
	return strings.TrimSpace(stmt.Account.Name)
}

func parseCamtAmount(amount camtAmount, fallbackCurrency string) (decimal.Decimal, string, error) {
	value := strings.TrimSpace(amount.Value)
	if value == "" {
		return decimal.Zero, "", errors.New("missing amount value")
	}
	parsed, err := decimal.NewFromString(value)
	if err != nil {
		return decimal.Zero, "", fmt.Errorf("invalid amount %q", value)
	}
	if parsed.IsNegative() {
		return decimal.Zero, "", fmt.Errorf("amount %q is negative; camt.053 amounts are unsigned and direction comes from CdtDbtInd", value)
	}
	currency := strings.ToUpper(strings.TrimSpace(amount.Currency))
	if currency == "" {
		currency = strings.ToUpper(strings.TrimSpace(fallbackCurrency))
	}
	if len(currency) != 3 || !isASCIILetters(currency) {
		return decimal.Zero, "", fmt.Errorf("invalid currency %q", currency)
	}
	return parsed, currency, nil
}

func isASCIILetters(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 'A' || s[i] > 'Z' {
			return false
		}
	}
	return len(s) > 0
}

func camtSign(indicator string) (decimal.Decimal, error) {
	switch strings.ToUpper(strings.TrimSpace(indicator)) {
	case "CRDT":
		return decimal.NewFromInt(1), nil
	case "DBIT":
		return decimal.NewFromInt(-1), nil
	default:
		return decimal.Zero, fmt.Errorf("invalid CdtDbtInd %q (expected CRDT or DBIT)", indicator)
	}
}

func parseCamtBool(value string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "false", "0":
		return false, nil
	case "true", "1":
		return true, nil
	default:
		return false, fmt.Errorf("not a boolean: %q", value)
	}
}

func camtEntryDate(entry *camtEntry) (time.Time, error) {
	for _, candidate := range []camtDate{entry.BookingDate, entry.ValueDate} {
		if v := strings.TrimSpace(candidate.DateTime); v != "" {
			return parseCamtDateTime(v)
		}
		if v := strings.TrimSpace(candidate.Date); v != "" {
			parsed, err := time.Parse("2006-01-02", v)
			if err != nil {
				return time.Time{}, fmt.Errorf("invalid booking/value date %q", v)
			}
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, errors.New("entry has no BookgDt or ValDt")
}

func parseCamtDateTime(value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid date-time %q", value)
}

func camtEntryDescription(entry *camtEntry) string {
	if v := strings.TrimSpace(entry.AdditionalInfo); v != "" {
		return v
	}
	if v := entry.BankTxCode.value(); v != "" {
		return v
	}
	return "camt.053 entry"
}

func camtDetailDescription(tx *camtTransactionDetails, entry *camtEntry, sign decimal.Decimal) string {
	if v := strings.TrimSpace(tx.AdditionalInfo); v != "" {
		return v
	}
	var unstructured []string
	for _, line := range tx.Remittance.Unstructured {
		if line = strings.TrimSpace(line); line != "" {
			unstructured = append(unstructured, line)
		}
	}
	if len(unstructured) > 0 {
		return strings.Join(unstructured, " ")
	}
	if v := camtCounterparty(tx, sign); v != "" {
		return v
	}
	if v := strings.TrimSpace(entry.AdditionalInfo); v != "" {
		return v
	}
	if v := tx.BankTransactionCode.value(); v != "" {
		return v
	}
	return camtEntryDescription(entry)
}

func camtCounterparty(tx *camtTransactionDetails, sign decimal.Decimal) string {
	// For a credit the counterparty is the debtor; for a debit, the creditor.
	if sign.IsPositive() {
		return firstNonEmpty(strings.TrimSpace(tx.RelatedParties.Debtor.Name), strings.TrimSpace(tx.RelatedParties.Creditor.Name))
	}
	return firstNonEmpty(strings.TrimSpace(tx.RelatedParties.Creditor.Name), strings.TrimSpace(tx.RelatedParties.Debtor.Name))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func truncateRunes(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}
