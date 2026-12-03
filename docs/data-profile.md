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

## Silver DQ findings (Phase 2, first run 2026-12-03, `governance.dq_scorecard`)
No rows quarantined: every ERROR rule passes at 100%. Findings are WARN-level, measured and published:
| Rule | Failed | What it means |
|---|---|---|
| POS_DATE_FORMAT_STANDARD | 71,306 / 91,482 | Vendor switched valuation-date format mid-file (`02/03/2025` vs `2/13/2025`) |
| POS_SECMASTER_FRESH | 44,354 | Security master business date 2024-09-09 is ~5 months older than positions (Feb 2025) |
| POS_SECMASTER_REFERENCE_FOUND | 5,995 | Non-cash positions with no security master record |
| POS_FX_CONSISTENT | 1,550 | Base MV ≠ local MV ÷ FX rate (rate quoted local per base) |
| POS_ISIN_PRESENT_FOR_SECURITIES | 452 | Non-cash positions without an ISIN |
| POS_PRICE_NON_NEGATIVE | 309 | Negative prices on non-cash instruments (likely derivatives; review) |
| POS_MATURITY_AFTER_VALUATION | 118 | Positions in instruments already past maturity |
| SM_ISSUER_PRESENT | 214 / 2,244 | Securities with no issuer name |
| SP_RATING_CURRENT / SP_BBG_RETURN_OK | 4 / 2 of 27 | Ratings older than 2 years; 2 Bloomberg rows with return code -1 |
| Top holdings: underweight_section_is_underweight | 19 / 20 | Source report's "Top 20 Underweight" section lists mostly overweight positions |
| data_dictionary.definition_present | 1 / 39 | A glossary term without a definition |

Other corrections versus the MSc build:
- **Unrealised P&L** was `LOCAL_MARKET_VALUE − BASE_BOOK_COST`, which mixes currencies. Silver computes base − base.
- **Ratings matching**: the MSc keyword match applied the rating of *Deutsche Bank AG/Cayman Islands* (a branch) to
  Deutsche Bank AG positions (90 rows). Silver proposes this as a MEDIUM-confidence BRANCH_TO_PARENT link that is
  **not applied** until a data steward approves it. IG rows: MSc 146 → Silver 56 (Solvay, Syensqo); SIG 11 (Samsonite).
- **Performance weights** are for the Global Emerging Markets Equity Fund at 2025-11-30, not the Asia ex-Japan
  positions (Feb 2025). They are a standalone data product, not a reconciliation target. Each report sums to 100%,
  and the Top 20 total (56.69%) matches the report's own fund summary.

## Positions control break
The positions break means either one record was dropped or the SOF header record is missing from the
delivered file (the security master file has one). Confirm with the data owner whether this is an artefact of
creating the dummy data. Either way, it is exactly the kind of check that is manual today.
The MSc Bronze loaded the EOF trailer as a position row (91,483 rows). The new Bronze has 91,482.

## Defects found in the MSc build (each becomes a demo point for automated DQ)
1. `bronze_security_master` header mis-parsed: the real column names sit in data row 1.
2. EOF trailer row ingested as a position.
3. Dates stored as strings.
4. Silver does not persist the security master enrichment (issuer, country of exposure) that the report describes.
