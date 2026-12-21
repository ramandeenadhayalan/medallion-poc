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

## Gold findings (Phase 3, 2026-12-03)
- **End-to-end reconciliation ties**: 91,482 rows Bronze = Silver (0 quarantined) = Gold, and base market value
  difference 0.00, on all 16 valuation dates (`governance.pipeline_reconciliation`).
- **Firm AUM on the latest date (24 Feb 2025) is £18.02bn** across 92 accounts (`gold.positions_metrics`).
- **The MSc totals mixed currencies and dates.** Summing base market value the MSc way (all dates, 8 base
  currencies treated as one) gives 755.6bn, about 42× the correct figure. Even one date summed in mixed currencies
  gives 55.4bn against £18.0bn. The ANOVA and OLS inputs inherit this, so those results need re-running on GBP values.
- **AUM growth is mostly onboarding**: accounts go from 20 (£7.4bn, 3 Feb) to 92 (£18.0bn, 24 Feb), with the jump
  from 19 Feb. Board charts must show AUM per account cohort or per like-for-like account set, not raw growth.
- **FX**: GBP rates for all 8 base currencies were derived from the custodian's own rates. 7 are direct; DKK is
  triangulated via USD. Rates agree across all positions on a date (0% spread over 2,123 currency pairs), and
  100% of positions convert to GBP. GBP per USD runs 0.791–0.807 over the period, which is plausible.
- **Issuer concentration**: the largest "issuer" is *no security master record* (£1.37bn, 7.7% of non-cash AUM,
  67 accounts). The reference-data gap is the biggest single concentration risk blind spot.
- **Credit**: only £38m of £18.0bn (0.2% of security positions) carries an S&P rating, because the Bloomberg
  request covered 27 issuers. Production needs a full-universe ratings request.
- **DQ warning rate is 100% of positions** on recent dates, driven by the date-format drift and stale security
  master rules. The warnings are real, but rule-level rates (`governance.dq_scorecard`) are the useful view.

## Governance findings (Phase 4, 2026-12-04)
- **Policy controls**: 14 automated controls across 5 policies (`governance.policy_compliance`). The ones that
  fail are real data issues, not build gaps: the vendor control break (DQ-03), 84% reference-data coverage against
  a 95% target (DQ-04), and a security master 168 days older than the positions (DQ-05).
- **Masking**: client identifiers (6 column types, every layer) are pseudonymised for anyone outside
  `client_data_readers`. Pseudonyms are consistent, so counts and joins still work (92 accounts, £18.02bn
  unchanged when masked). The untagged MSc baseline table is not masked, which shows why classification must be
  automatic rather than manual.
- **Masking correction (2026-12-21)**: the 4 December refresh read Bronze through the masking policy, so Silver and Gold
  stored pseudonyms instead of client codes, and Bronze `TNT_ACCOUNT_CODE` was never classified. Totals were unaffected,
  so no reconciliation control noticed. Fixed by exempting the pipeline identity and by checking lineage in CLS-02.
- **AI-drafted metadata**: in a side-by-side test on known-tricky columns, Llama 4 Maverick invented meanings
  (e.g. "mid-price/bid-price"), Llama 3.3 70B echoed column names, and gpt-oss-120b flagged what it did not know.
  With gpt-oss-120b, 118 of 182 drafts (65%) were accepted as written. The 64 edits were mostly currency
  (base amounts described as GBP, the same confusion behind the MSc totals), the FX quoting convention and
  percent vs fraction. Lesson for the board: AI removes most of the typing, and steward review remains essential.
- **Steward decision**: the Deutsche Bank AG / Cayman Islands branch rating link was REJECTED, so the MSc's
  misapplied rating can no longer reappear.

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
