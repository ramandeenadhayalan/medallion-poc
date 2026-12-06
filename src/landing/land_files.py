"""Landing adapter: simulates the vendor SFTP drop and prepares files for Bronze ingestion.

For every feed it:
  1. archives the delivered file byte-for-byte to /Volumes/<catalog>/landing/raw/<source>/<feed>/
  2. strips the vendor "envelope" (file header record e.g. SOF..., trailer record e.g. EOF,<count>,
     title rows above the column header) and writes a clean CSV to
     /Volumes/<catalog>/landing/inbound/<source>/<feed>/
  3. writes a control JSON (header/trailer records, control count, actual row count, checksum) to
     /Volumes/<catalog>/landing/inbound/_control/

Bronze (Auto Loader) ingests the clean CSVs and the control JSON. Silver reconciles row counts against the
vendor's control totals. This step does what a file-transfer/ETL tool does today, as plain auditable code.

Values are written as text exactly as delivered. Typing happens in Silver.
File names carry a content hash, so re-running with unchanged files is idempotent (Auto Loader skips them).
"""
import argparse
import csv
import datetime as dt
import glob
import hashlib
import json
import os
import shutil

import openpyxl

ENVELOPE_HEADER_TAGS = {"SOF", "HDR", "HEADER"}
ENVELOPE_TRAILER_TAGS = {"EOF", "TRL", "TRAILER"}

SP_FILE = "S&P - Ratings file for DAP project.xlsx"
PERF_FILE = "Performance Weights - November 2025.xlsx"

# Header modes:
#   "auto"        - vendor envelope (SOF/EOF) stripped, first full-width row is the column header
#   "none"        - formatted report sheet: keep every row and column positionally (C0..Cn), parse in Silver
#   "bbg_dl"      - Bloomberg Data License reply file: START-OF-FILE, header params (KEY=VALUE),
#                   START-OF-FIELDS .. END-OF-FIELDS (field list), START-OF-DATA .. END-OF-DATA
#                   (SECURITY | RCODE | NFIELDS | values...), END-OF-FILE
# source_system, feed, relative path under source_dir, file type, sheet (xlsx only), header mode.
# A path may be a glob pattern that must match exactly one file, so firm-specific vendor file names stay out of code.
FEEDS = [
    ("northern_trust", "positions", "Python Code - Original/BACKDATED_POSITIONS.csv", "csv", None, "auto"),
    ("northern_trust", "security_master",
     "Security Master file for DAP analysis - NT_*ASSETREFERENCE.xlsx", "xlsx", 0, "auto"),
    ("bloomberg", "sp_ratings", SP_FILE, "xlsx", "20231212_000050_credit_risk_sp", "bbg_dl"),
    ("bloomberg", "sp_ratings_msc_subset", SP_FILE, "xlsx", "Sheet1", "auto"),
    ("fh_performance", "weights_asset", PERF_FILE, "xlsx", "Performance Weights - Asset", "none"),
    ("fh_performance", "weights_sector", PERF_FILE, "xlsx", "Performance Weights - Sector", "none"),
    ("fh_performance", "weights_country", PERF_FILE, "xlsx", "Performance Weights - Country", "none"),
    ("fh_performance", "weights_region", PERF_FILE, "xlsx", "Performance Weights - Region", "none"),
    ("fh_data_office", "data_dictionary", "*POSITIONS_Analysis.xlsx", "xlsx", "Data Dictionary", "auto"),
]


def resolve(source_dir, rel):
    """Return the delivered file for a FEEDS path; glob patterns must match exactly one file."""
    path = os.path.join(source_dir, rel)
    if not any(ch in rel for ch in "*?["):
        return path
    hits = glob.glob(path)
    if len(hits) != 1:
        raise FileNotFoundError(f"expected exactly one file matching {rel!r} in {source_dir}, found {len(hits)}")
    return hits[0]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cell_text(v):
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    return str(v).strip()


def is_blank(row):
    return all(c == "" for c in row)


def number_rows(rows):
    """Prefix each row with its 1-based line number in the delivered file (kept as SOURCE_ROW_NUMBER)."""
    return [[str(i + 1)] + r for i, r in enumerate(rows)]


def strip_envelope(rows):
    while rows and is_blank(rows[-1][1:]):
        rows.pop()
    file_header = trailer = None
    if rows and len(rows[0]) > 1 and rows[0][1].upper() in ENVELOPE_HEADER_TAGS:
        file_header = rows.pop(0)[1:]
    if rows and len(rows[-1]) > 1 and rows[-1][1].upper() in ENVELOPE_TRAILER_TAGS:
        trailer = rows.pop()[1:]
    return rows, file_header, trailer


def dedupe(names):
    seen, cols = {}, []
    for i, h in enumerate(names):
        name = h or f"_c{i}"
        seen[name] = seen.get(name, 0) + 1
        cols.append(name if seen[name] == 1 else f"{name}_{seen[name]}")
    return cols


def positional(rows):
    """Header mode 'none': every non-blank row is data, columns are positional (C0..Cn)."""
    rows, file_header, trailer = strip_envelope(rows)
    data = [r for r in rows if not is_blank(r[1:])]
    width = max(len(r) for r in data) - 1
    while width and all(len(r) <= width or r[width] == "" for r in data):
        width -= 1
    cols = ["SOURCE_ROW_NUMBER"] + [f"C{i}" for i in range(width)]
    data = [(r + [""] * (width + 1))[:width + 1] for r in data]
    return cols, data, file_header, trailer, []


def bloomberg_dl(rows):
    """Parse a Bloomberg Data License reply. Header params become the file header record, the field block
    names the columns, and anything after END-OF-DATA (e.g. TIMEFINISHED) becomes the trailer record."""
    tag = lambda r: r[1].strip().upper() if len(r) > 1 else ""
    idx = {tag(r): i for i, r in enumerate(rows) if tag(r).startswith(("START-OF-", "END-OF-"))}
    params = [r[1] for r in rows[idx["START-OF-FILE"] + 1: idx["START-OF-FIELDS"]] if not is_blank(r[1:])]
    fields = [r[1] for r in rows[idx["START-OF-FIELDS"] + 1: idx["END-OF-FIELDS"]] if not is_blank(r[1:])]
    data = [r for r in rows[idx["START-OF-DATA"] + 1: idx["END-OF-DATA"]] if not is_blank(r[1:])]
    trailer = [c for r in rows[idx["END-OF-DATA"] + 1: idx.get("END-OF-FILE", len(rows))] for c in r[1:] if c]
    names = ["SECURITY_ID", "BBG_RETURN_CODE", "BBG_FIELD_COUNT"] + fields
    cols = ["SOURCE_ROW_NUMBER"] + dedupe(names)
    data = [(r + [""] * len(cols))[:len(cols)] for r in data]
    return cols, data, ["START-OF-FILE"] + params, trailer or None, []


def split_envelope(rows):
    """rows: numbered rows (first cell = source row number). Returns
    (columns, data_rows, file_header_record, trailer_record, preamble)."""
    rows, file_header, trailer = strip_envelope(rows)
    # The column header is the first row that is at least half as wide as the widest row (skips title rows).
    width = max((sum(1 for c in r[1:] if c) for r in rows), default=0)
    hdr_idx = next(i for i, r in enumerate(rows) if sum(1 for c in r[1:] if c) >= max(1, width / 2))
    preamble = [r[1:] for r in rows[:hdr_idx]]
    header, data = rows[hdr_idx], rows[hdr_idx + 1:]
    data = [r for r in data if not is_blank(r[1:])]
    # Drop trailing columns that have neither a name nor any data.
    ncols = len(header)
    while ncols > 1 and header[ncols - 1] == "" and all(len(r) < ncols or r[ncols - 1] == "" for r in data):
        ncols -= 1
    cols = ["SOURCE_ROW_NUMBER"] + dedupe(header[1:ncols])
    data = [(r + [""] * ncols)[:ncols] for r in data]
    return cols, data, file_header, trailer, preamble


def read_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        return [[c.strip() for c in r] for r in csv.reader(f)]


def read_xlsx(path, sheet):
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    ws = wb.worksheets[sheet] if isinstance(sheet, int) else wb[sheet]
    rows = [[cell_text(c) for c in r] for r in ws.iter_rows(values_only=True)]
    wb.close()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", required=True)
    ap.add_argument("--catalog", required=True)
    a = ap.parse_args()

    raw_root = f"/Volumes/{a.catalog}/landing/raw"
    inbound_root = f"/Volumes/{a.catalog}/landing/inbound"
    landed_at = dt.datetime.now(dt.timezone.utc).isoformat()
    os.makedirs(f"{inbound_root}/_control", exist_ok=True)

    for source, feed, rel, ftype, sheet, mode in FEEDS:
        src = resolve(a.source_dir, rel)
        digest = sha256(src)
        tag = digest[:12]

        raw_dir = f"{raw_root}/{source}/{feed}"
        os.makedirs(raw_dir, exist_ok=True)
        shutil.copyfile(src, f"{raw_dir}/{os.path.basename(src)}")

        rows = number_rows(read_csv(src) if ftype == "csv" else read_xlsx(src, sheet))
        if mode == "auto":
            cols, data, file_header, trailer, preamble = split_envelope(rows)
        elif mode == "none":
            cols, data, file_header, trailer, preamble = positional(rows)
        else:
            cols, data, file_header, trailer, preamble = bloomberg_dl(rows)

        out_dir = f"{inbound_root}/{source}/{feed}"
        os.makedirs(out_dir, exist_ok=True)
        out_file = f"{out_dir}/{feed}__{tag}.csv"
        with open(out_file, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
            w.writerow(cols)
            w.writerows(data)

        control_count = None
        if trailer and len(trailer) > 1 and trailer[1].isdigit():
            control_count = int(trailer[1])
        control = {
            "source_system": source,
            "feed": feed,
            "source_file": src,
            "source_sheet": sheet if isinstance(sheet, str) else None,
            "source_sha256": digest,
            "landed_file": out_file,
            "landed_at": landed_at,
            "file_header_record": [c for c in file_header if c] if file_header else None,
            "trailer_record": [c for c in trailer if c] if trailer else None,
            "trailer_control_count": control_count,
            "header_mode": mode,
            "data_rows": len(data),
            # Lines in the delivered file incl. envelope + column header. Vendors' trailer counts use this basis.
            "physical_lines": len(data) + (1 if file_header else 0) + (1 if trailer else 0)
                              + (1 if mode == "auto" else 0) + len(preamble),
            "column_count": len(cols),
            "preamble_rows": [[c for c in r if c] for r in preamble],
        }
        with open(f"{inbound_root}/_control/{source}__{feed}__{tag}.json", "w") as f:
            json.dump(control, f)

        print(f"[{source}/{feed}] rows={len(data)} cols={len(cols)} control_count={control_count} "
              f"header_rec={control['file_header_record']} preamble={len(preamble)}")
        print(f"    columns: {cols[:15]}{' ...' if len(cols) > 15 else ''}")
        for r in data[:2]:
            print(f"    sample: {r[:10]}")


if __name__ == "__main__":
    main()
