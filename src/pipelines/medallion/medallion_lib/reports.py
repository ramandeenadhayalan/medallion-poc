"""Parser for formatted performance-weights report sheets landed positionally (C0..Cn).

Layout rules, derived from the delivered reports:
  - metadata: a row whose first non-empty cell is Account / Currency / Date / Period; the value is the next
    non-empty cell to the right.
  - column header: the row containing 'Product End Weight'. A directly preceding label-only row (e.g. 'ISIN')
    is merged into it. Each header owns the columns from its position up to the next header's position, which
    absorbs merged-cell offsets in the source spreadsheet.
  - section titles: a row with a single text cell after the header (e.g. 'Top 20 Overweight Vs. Benchmark').
  - fund statistics: a label row containing 'No. Stocks in Fund', with values in the following row at the same columns.
  - notes: rows starting with 'N.B.'.
"""
import datetime as dt
import math

META = {"Account": "FUND_NAME", "Currency": "CURRENCY", "Date": "AS_OF_DATE", "Period": "PERIOD"}


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _present(v):
    return v is not None and not (isinstance(v, float) and math.isnan(v)) and str(v).strip() != ""


def _date(v):
    return dt.date.fromisoformat(str(v)[:10]) if v else None


def parse(rows: list[tuple[int, list]]):
    """rows: [(source_row_number, [C0..Cn])] in source order. Returns (meta, headers, records, stats, notes)."""
    cells = [(r, {i: " ".join(str(v).split()) for i, v in enumerate(vals) if _present(v)}) for r, vals in rows]
    meta, stats, notes, records = {}, {}, [], []
    hdr_pos = next((k for k, (_, c) in enumerate(cells) if "Product End Weight" in c.values()), None)
    if hdr_pos is None:
        return meta, [], records, stats, notes

    headers = dict(cells[hdr_pos][1])
    prev_r, prev = cells[hdr_pos - 1]
    if prev and all(_num(v) is None for v in prev.values()) and not any(v in META for v in prev.values()) \
            and prev_r == cells[hdr_pos][0] - 1:
        headers.update(prev)
    headers = sorted(headers.items())

    for k, (r, c) in enumerate(cells):
        if not c:
            continue
        first = c[min(c)]
        if first in META and k < hdr_pos:
            rest = [c[i] for i in sorted(c) if i > min(c)]
            meta[META[first]] = rest[0] if rest else None
        elif "No. Stocks in Fund" in c.values() and k + 1 < len(cells):
            nxt = cells[k + 1][1]
            for i, label in c.items():
                if i in nxt:
                    stats[label.strip()] = _num(nxt[i])

    section = None
    for r, c in cells[hdr_pos + 1:]:
        if not c:
            continue
        first = c[min(c)]
        if first.startswith("N.B."):
            notes.append(first)
            continue
        if len(c) == 1 and _num(first) is None:
            section = first
            continue
        rec = {"SOURCE_ROW_NUMBER": r, "SECTION": section}
        for n, (pos, label) in enumerate(headers):
            end = headers[n + 1][0] if n + 1 < len(headers) else 10 ** 6
            vals = [c[i] for i in sorted(c) if pos <= i < end]
            rec[label] = vals[0] if vals else None
        records.append(rec)
    return meta, [h for _, h in headers], records, stats, notes


WEIGHT_COLUMNS = ["REPORT", "FUND_NAME", "CURRENCY", "AS_OF_DATE", "PERIOD", "BUCKET_NAME", "PRODUCT_WEIGHT_PCT",
                  "BENCHMARK_WEIGHT_PCT", "RELATIVE_WEIGHT_PCT", "IS_TOTAL", "SOURCE_NOTE", "SOURCE_ROW_NUMBER"]
HOLDING_COLUMNS = ["FUND_NAME", "AS_OF_DATE", "SECTION", "SECTION_RANK", "SECURITY_NAME", "ISIN", "SEDOL",
                   "COUNTRY_OF_LISTING", "PRODUCT_WEIGHT_PCT", "BENCHMARK_WEIGHT_PCT", "RELATIVE_WEIGHT_PCT",
                   "SOURCE_ROW_NUMBER"]
SUMMARY_COLUMNS = ["FUND_NAME", "AS_OF_DATE", "METRIC", "VALUE"]


def weight_rows(rows, report: str):
    meta, headers, recs, _, notes = parse(rows)
    name_col = next((h for h in headers if h.endswith("Name")), headers[0] if headers else None)
    out = []
    for rec in recs:
        bucket = rec.get(name_col)
        if not bucket:
            continue
        out.append((report.upper(), meta.get("FUND_NAME"), meta.get("CURRENCY"), _date(meta.get("AS_OF_DATE")),
                    meta.get("PERIOD"), bucket, _num(rec.get("Product End Weight")),
                    _num(rec.get("Benchmark End Weight")), _num(rec.get("Relative End Weight")),
                    bucket.startswith("Total"), "; ".join(notes) or None, rec["SOURCE_ROW_NUMBER"]))
    return out


def holding_rows(rows):
    meta, _, recs, _, _ = parse(rows)
    out, rank = [], {}
    for rec in recs:
        name = rec.get("Security Name")
        if not name:
            continue
        sec = rec.get("SECTION")
        rank[sec] = rank.get(sec, 0) + 1
        out.append((meta.get("FUND_NAME"), _date(meta.get("AS_OF_DATE")), sec, rank[sec], name, rec.get("ISIN"),
                    rec.get("SEDOL"), rec.get("Country of Listing"), _num(rec.get("Product End Weight")),
                    _num(rec.get("Benchmark End Weight")), _num(rec.get("Relative End Weight")),
                    rec["SOURCE_ROW_NUMBER"]))
    return out


def summary_rows(rows):
    meta, _, _, stats, _ = parse(rows)
    return [(meta.get("FUND_NAME"), _date(meta.get("AS_OF_DATE")), k, v) for k, v in stats.items()]
