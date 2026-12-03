# Baseline data profile (MSc tables, `workspace.default`), 2026-12-03

## Positions (`silver_backdated_positions`, 91,483 rows)
- 17 distinct `VALUATION_DATE` values, stored as STRING. One value is `EOF`, a file trailer loaded as data.
- 94 client accounts, 2,316 NT security codes, 2,051 ISINs. **41,532 rows have no ISIN** (mostly cash and adjustments).
- 35 asset currencies, 8 portfolio base currencies.
- Asset classes by row count: Adjustments To Cash 36,030; Equities 29,543; Fixed Income 19,737;
  Cash & Equivalents 5,251; Other Assets 908; Sukuk 10; Liabilities 3; **NULL 1** (the EOF row).

## Security master join (positions `TNT_SECURITY_CODE` → secmaster `NORTHERN TRUST SECURITY CODE`)
- The headline match is 44,354 rows (48.5%) and 1,739 securities, which reproduces the MSc figure.
- **The headline understates it.** 41,133 unmatched rows are cash or cash adjustments, which a security
  master is not expected to cover. Excluding cash, about **88% of security positions match**.
- The real gaps are **3,305 Fixed Income, 1,892 Equities and 790 Other Assets rows** with no reference
  data. These become a data quality exception report rather than a footnote.

## S&P ratings
- Only 27 issuers. Silver buckets: NR 91,326, IG 146, SIG 11. The MSc matched issuers by keyword on asset
  description. Replace this with an issuer-key join (secmaster `ISSUER CODE` / Bloomberg company ID) where possible.
- The vendor sheet `20231212_000050_credit_risk_sp` is a full **Bloomberg Data License reply file**
  (START-OF-FILE, `PROGRAMNAME=getdata`, 151-field list, data block, END-OF-FILE). Its data block holds the
  **same 27 issuers**. The 27-row `Sheet1` is just that block pasted with headers, so coverage is limited by the
  request universe, not the parsing. Production needs a request covering the full issuer universe.

## File-level reconciliation (Phase 1, automated in landing → `bronze.feed_control`)
| Feed | Data rows | Physical lines | Vendor control | Result |
|---|---|---|---|---|
| NT security master | 2,244 | 2,247 (SOF + header + data + EOF) | 2,247 | ✅ reconciles. The vendor counts all lines |
| NT positions | 91,482 | 91,484 (header + data + EOF, **no SOF record**) | 91,485 | ❌ **break of 1 line** |

The positions break means either one record was dropped or the SOF header record is missing from the
delivered file (the security master file has one). Confirm with the data owner whether this is an artefact of
creating the dummy data. Either way, it is exactly the kind of check that is manual today.
The MSc Bronze loaded the EOF trailer as a position row (91,483 rows). The new Bronze has 91,482.

## Defects found in the MSc build (each becomes a demo point for automated DQ)
1. `bronze_security_master` header mis-parsed: the real column names sit in data row 1.
2. EOF trailer row ingested as a position.
3. Dates stored as strings.
4. Silver does not persist the security master enrichment (issuer, country of exposure) that the report describes.
