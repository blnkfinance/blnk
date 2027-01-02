# camt.053 statement import

`POST /reconciliation/upload` accepts ISO 20022 camt.053 bank-to-customer
statements (`camt.053.001.02` and `camt.053.001.08`) alongside CSV and JSON.
Format detection sniffs the content, so a statement delivered as `.xml`,
`.txt`, `.camt`, or with no extension is still recognised; the filename
extension does not need to be corrected first.

```bash
curl -X POST http://localhost:5001/reconciliation/upload \
  -F "source=bank-one" \
  -F "file=@statement.xml"
# {"upload_id":"upload_...","record_count":4,"source":"bank-one"}
```

The imported rows are ordinary external transactions under the returned
`upload_id`, so reconciliation then works exactly as for CSV/JSON: create
matching rules and call `POST /reconciliation/start` (or
`start-instant` is not needed) with that `upload_id`.

## How entries map

- **Signed amounts.** `CRDT` entries import as positive amounts and `DBIT`
  entries as negative amounts, matching how debit/refund movements appear
  in the ledger. Write matching rules against the signed amount.
- **Reversals.** `RvslInd` does not flip the sign again. In camt.053 the
  `CdtDbtInd` already reflects the cash effect of the reversal booking
  (a reversal of a credit is a `DBIT` entry), unlike MT940 `RC`/`RD`
  marks.
- **Batched entries.** An entry with several `TxDtls` (a batch booking)
  flattens to one external transaction per detail, each with its own
  reference, counterparty and amount. The flattened signed sum must equal
  the entry amount, and `Btch/NbOfTxs`/`TtlAmt` must agree when present.
  A single detail keeps the booked entry amount, which is net of charges
  even when `TxAmt` is gross. A detail amount denominated in a foreign
  currency (the FX leg, usually `InstdAmt`) is not used for the booked
  movement.
- **Reference.** The first available of `EndToEndId` (unless
  `NOTPROVIDED`), `TxId`, account servicer reference, `UETR`, and
  `InstrId`. Match on this with a `reference` rule when your ledger
  references carry the end-to-end ID.
- **Date.** Booking date (`BookgDt`), falling back to value date
  (`ValDt`). Date-only values import at midnight UTC.
- **Non-booked entries.** Only `BOOK` entries import. `PDNG` and other
  statuses are skipped and excluded from balance validation, so an
  intraday file cannot reconcile money that has not booked.
- **Encodings.** UTF-8, UTF-16 (with BOM), ISO-8859-1 and Windows-1252
  statements are accepted.

## Validation and safety

The whole file is parsed and validated before any row is stored, so a
rejected statement imports nothing. Where a statement carries opening
(`OPBD`, or `PRCD`) and closing (`CLBD`) booked balances for a currency,
opening plus the signed booked entries must equal closing exactly, or the
upload fails with the three amounts in the error. `DOCTYPE` declarations
are rejected outright — camt.053 documents never need one — which closes
off XXE and entity-expansion attacks; external entities are never
resolved. Input size and transaction count are capped.

## Re-uploads and overlapping statements

Imported transaction IDs are deterministic hashes of the account and the
bank's servicer/transaction reference. Re-uploading the same statement
therefore imports nothing twice: `record_count` counts only newly stored
rows, and an overlapping statement (for example a monthly file after daily
files) imports only its new entries, ready to reconcile on their own. If
an ID reappears with a different amount, currency or reference, the upload
fails with a conflict instead of silently skipping or overwriting.

Entries with no bank reference at all fall back to a content hash with an
occurrence ordinal. That de-duplicates a re-upload of the same file and
keeps two identical payments as two rows, but cannot reliably recognise
the same entry across two different files — prefer statements that carry
`AcctSvcrRef`.
