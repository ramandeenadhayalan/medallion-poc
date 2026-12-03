"""Rule catalogue: one place, versioned in git, reviewed like code. Published to governance.dq_rules."""
from medallion_lib.dq import Rule

ISIN_RX = "'^[A-Z]{2}[A-Z0-9]{9}[0-9]$'"

POSITIONS = [
    Rule("POS_VALUATION_DATE_VALID", "positions", "VALUATION_DATE", "Validity", "ERROR",
         "VALUATION_DATE IS NOT NULL", "Valuation date is present and parses as a date."),
    Rule("POS_CLIENT_ACCOUNT_PRESENT", "positions", "CLIENT_ACCOUNT_CODE", "Completeness", "ERROR",
         "CLIENT_ACCOUNT_CODE IS NOT NULL", "Every position belongs to a client account."),
    Rule("POS_SECURITY_CODE_PRESENT", "positions", "NT_SECURITY_CODE", "Completeness", "ERROR",
         "NT_SECURITY_CODE IS NOT NULL", "Every position carries the Northern Trust security code."),
    Rule("POS_NUMERICS_PARSE", "positions", "*", "Validity", "ERROR",
         "size(_CAST_FAILURES) = 0", "All delivered numeric/date values parse to their target type."),
    Rule("POS_KEY_UNIQUE", "positions", "POSITION_KEY", "Uniqueness", "ERROR",
         "_KEY_COUNT = 1", "Position key (date, account, security, allocation/transaction/contract refs, sub-class) is unique."),
    Rule("POS_BASE_MV_PRESENT", "positions", "BASE_MARKET_VALUE", "Completeness", "ERROR",
         "BASE_MARKET_VALUE IS NOT NULL", "Base-currency market value is present."),
    Rule("POS_ISIN_FORMAT", "positions", "ISIN", "Validity", "WARN",
         f"ISIN IS NULL OR ISIN RLIKE {ISIN_RX}", "ISIN, when supplied, is 12 characters in ISO 6166 shape."),
    Rule("POS_ISIN_PRESENT_FOR_SECURITIES", "positions", "ISIN", "Completeness", "WARN",
         "IS_CASH OR ISIN IS NOT NULL", "Non-cash positions carry an ISIN."),
    Rule("POS_CURRENCY_CODE", "positions", "ASSET_CURRENCY", "Validity", "WARN",
         "ASSET_CURRENCY RLIKE '^[A-Z]{3}$'", "Asset currency is an ISO 4217 three-letter code."),
    Rule("POS_FX_CONSISTENT", "positions", "BASE_MARKET_VALUE", "Consistency", "WARN",
         "FX_RATE_TO_BASE IS NULL OR FX_RATE_TO_BASE = 0 OR "
         "abs(LOCAL_MARKET_VALUE / FX_RATE_TO_BASE - BASE_MARKET_VALUE) <= greatest(1, abs(BASE_MARKET_VALUE) * 0.001)",
         "Base market value equals local market value / FX rate (rate quoted local per base), within 0.1% or 1 unit."),
    Rule("POS_MATURITY_AFTER_VALUATION", "positions", "MATURITY_DATE", "Validity", "WARN",
         "MATURITY_DATE IS NULL OR MATURITY_DATE >= VALUATION_DATE", "Held instruments have not already matured."),
    Rule("POS_PRICE_NON_NEGATIVE", "positions", "MARKET_PRICE", "Validity", "WARN",
         "MARKET_PRICE IS NULL OR MARKET_PRICE >= 0 OR IS_CASH", "Market price of non-cash instruments is not negative."),
    Rule("POS_DATE_FORMAT_STANDARD", "positions", "VALUATION_DATE", "Consistency", "WARN",
         "_VALUATION_DATE_RAW RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'",
         "Vendor delivers valuation date in one consistent format (MM/DD/YYYY)."),
    Rule("POS_SECMASTER_REFERENCE_FOUND", "positions", "NT_SECURITY_CODE", "Integrity", "WARN",
         "IS_CASH OR SECMASTER_MATCHED", "Non-cash positions resolve to a security master record."),
    Rule("POS_SECMASTER_FRESH", "positions", "SM_BUSINESS_DATE", "Timeliness", "WARN",
         "NOT SECMASTER_MATCHED OR datediff(VALUATION_DATE, SM_BUSINESS_DATE) <= 31",
         "Security reference data used for enrichment is no more than 31 days older than the position."),
]

SECURITY_MASTER = [
    Rule("SM_CODE_PRESENT", "security_master", "NT_SECURITY_CODE", "Completeness", "ERROR",
         "NT_SECURITY_CODE IS NOT NULL", "Every security has a Northern Trust security code."),
    Rule("SM_CODE_UNIQUE", "security_master", "NT_SECURITY_CODE", "Uniqueness", "ERROR",
         "_KEY_COUNT = 1", "Northern Trust security code is unique."),
    Rule("SM_ISIN_FORMAT", "security_master", "ISIN", "Validity", "WARN",
         f"ISIN IS NULL OR ISIN RLIKE {ISIN_RX}", "ISIN, when supplied, has the ISO 6166 shape."),
    Rule("SM_ISSUER_PRESENT", "security_master", "ISSUER_NAME", "Completeness", "WARN",
         "ISSUER_NAME IS NOT NULL", "Issuer name is populated (needed for concentration and ratings)."),
    Rule("SM_EXPOSURE_COUNTRY_VALID", "security_master", "COUNTRY_OF_EXPOSURE", "Validity", "WARN",
         "COUNTRY_OF_EXPOSURE RLIKE '^[A-Z]{2}$'", "Country of exposure is an ISO 3166 alpha-2 code."),
    Rule("SM_MATURITY_AFTER_ISSUE", "security_master", "MATURITY_DATE", "Consistency", "WARN",
         "MATURITY_DATE IS NULL OR ISSUE_DATE IS NULL OR MATURITY_DATE >= ISSUE_DATE", "Maturity is not before issue."),
]

SP_RATINGS = [
    Rule("SP_COMPANY_ID_PRESENT", "sp_ratings", "BBG_COMPANY_ID", "Completeness", "ERROR",
         "BBG_COMPANY_ID IS NOT NULL", "Every rating row identifies the Bloomberg company."),
    Rule("SP_BBG_RETURN_OK", "sp_ratings", "BBG_RETURN_CODE", "Validity", "WARN",
         "BBG_RETURN_CODE = 0", "Bloomberg returned the request successfully (return code 0)."),
    Rule("SP_RATING_ON_SCALE", "sp_ratings", "SP_LT_FC_ISSUER_RATING", "Validity", "WARN",
         "SP_LT_FC_ISSUER_RATING IS NULL OR SP_RATING_BUCKET <> 'UNKNOWN'", "Rating is on the S&P long-term scale."),
    Rule("SP_RATING_CURRENT", "sp_ratings", "SP_RATING_DATE", "Timeliness", "WARN",
         "SP_RATING_DATE IS NULL OR datediff(EXTRACT_DATE, SP_RATING_DATE) <= 730",
         "Rating action is no more than 2 years older than the extract."),
]

ALL = POSITIONS + SECURITY_MASTER + SP_RATINGS
