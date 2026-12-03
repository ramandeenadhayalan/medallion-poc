"""Inbound feed registry shared by Bronze ingestion and Silver reconciliation."""

# (source_system, feed) -> Bronze table comment
FEEDS = {
    ("northern_trust", "positions"):
        "Northern Trust daily positions/holdings extract (custodian/middle-office feed). Raw, as delivered.",
    ("northern_trust", "security_master"):
        "Northern Trust asset reference (security master) extract NT_ASSETREFERENCE. Raw, as delivered.",
    ("bloomberg", "sp_ratings"):
        "Bloomberg Data License getdata reply: S&P issuer credit ratings (151 fields). Raw, as delivered.",
    ("bloomberg", "sp_ratings_msc_subset"):
        "27-issuer S&P ratings sheet used in the MSc baseline. Kept for comparison only.",
    ("fh_performance", "weights_asset"): "Asset-level weights report (top 20 holdings / over / underweights). Positional layout.",
    ("fh_performance", "weights_sector"): "Performance weights by sector report. Positional layout.",
    ("fh_performance", "weights_country"): "Performance weights by country report. Positional layout.",
    ("fh_performance", "weights_region"): "Performance weights by region report. Positional layout.",
    ("fh_data_office", "data_dictionary"):
        "Positions data dictionary maintained by the Data Office. Seed for the business glossary.",
}


def bronze_table(source_system: str, feed: str) -> str:
    return f"{source_system}_{feed}"
