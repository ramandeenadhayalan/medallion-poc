-- Certified positions metrics (Unity Catalog metric view).
-- One governed definition of AUM, book cost and unrealised P&L, reused by the dashboard, Genie and SQL users.
-- Market value is a balance, so the headline measures are semi-additive over Valuation Date: when the date is not
-- in the query, the latest date is used instead of summing across days (the MSc build summed across days and
-- across 8 base currencies).
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA gold;

CREATE OR REPLACE VIEW positions_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Certified positions metrics: AUM, book cost and unrealised P&L in GBP, by account, asset class, currency, country, issuer and S&P rating. Owner: Global Data Office.'
AS $$
version: 1.1
comment: >
  Certified positions metrics over gold.fct_position. All money measures are in GBP (reporting currency),
  converted from each account's base currency with rates implied by the custodian's FX rates.
  Point-in-time measures take the latest valuation date in scope when Valuation Date is not grouped.
source: gold.fct_position
dimensions:
  - name: Valuation Date
    expr: VALUATION_DATE
    comment: Custodian valuation date (business day).
    synonyms: [as of date, date, position date]
  - name: Client Account
    expr: CLIENT_ACCOUNT_CODE
    comment: Client account (portfolio) code.
    synonyms: [account, portfolio, fund account]
  - name: Base Currency
    expr: BASE_CURRENCY
    comment: The account's base (portfolio) currency.
  - name: Asset Class
    expr: ASSET_CLASS
    synonyms: [asset type]
  - name: Asset Subclass
    expr: ASSET_SUBCLASS
  - name: Asset Currency
    expr: ASSET_CURRENCY
    comment: Currency the instrument is denominated in.
    synonyms: [currency, local currency]
  - name: Listing Country
    expr: LISTING_COUNTRY
  - name: Exposure Country
    expr: EXPOSURE_COUNTRY
    comment: Country of economic exposure from the security master, falling back to listing country.
    synonyms: [country, country of risk]
  - name: Issuer
    expr: ISSUER_NAME
    synonyms: [issuer name, company]
  - name: Rating Bucket
    expr: SP_RATING_BUCKET
    comment: S&P rating bucket (IG investment grade, SIG sub-investment grade, DEFAULT, NR not rated).
    synonyms: [credit rating, rating, credit quality]
  - name: Is Cash
    expr: IS_CASH
  - name: DQ Status
    expr: DQ_STATUS
    comment: PASSED or PASSED_WITH_WARNINGS from the Silver data quality rules.
measures:
  - name: Market Value GBP
    expr: SUM(MARKET_VALUE_GBP)
    comment: Market value (AUM) in GBP. Latest valuation date in scope when the date is not grouped.
    synonyms: [AUM, assets under management, market value, MV]
    format:
      type: currency
      currency_code: GBP
      decimal_places: {type: exact, places: 0}
    window:
      - order: Valuation Date
        range: current
        semiadditive: last
  - name: Book Cost GBP
    expr: SUM(BOOK_COST_GBP)
    comment: Book cost in GBP at the valuation date's FX rate.
    synonyms: [cost, book value]
    format:
      type: currency
      currency_code: GBP
      decimal_places: {type: exact, places: 0}
    window:
      - order: Valuation Date
        range: current
        semiadditive: last
  - name: Unrealised PnL GBP
    expr: SUM(UNREALISED_PNL_GBP)
    comment: Market value minus book cost, both in base currency, converted to GBP.
    synonyms: [unrealised gain, P&L, profit and loss]
    format:
      type: currency
      currency_code: GBP
      decimal_places: {type: exact, places: 0}
    window:
      - order: Valuation Date
        range: current
        semiadditive: last
  - name: Unrealised PnL Pct
    expr: MEASURE(`Unrealised PnL GBP`) / NULLIF(MEASURE(`Book Cost GBP`), 0)
    comment: Unrealised P&L as a percentage of book cost.
    synonyms: [return on cost]
    format:
      type: percentage
      decimal_places: {type: exact, places: 2}
  - name: Positions
    expr: COUNT(1)
    comment: Number of position records (sums across dates, so filter one date for a holdings count).
  - name: Accounts
    expr: COUNT(DISTINCT CLIENT_ACCOUNT_CODE)
    comment: Distinct client accounts.
  - name: Securities
    expr: COUNT(DISTINCT NT_SECURITY_CODE) FILTER (WHERE NOT IS_CASH)
    comment: Distinct non-cash securities held.
$$;
