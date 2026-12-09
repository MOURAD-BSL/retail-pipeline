# /// script
# requires-python = ">=3.10"
# dependencies = ["duckdb>=1.1", "pandas>=2.2,<3"]
# ///
"""Rebuild retail.duckdb from online_retail_messy.csv and write DATA_ISSUES.md.

Run beside online_retail_messy.csv (or online_retail_messy.zip):
    uv run pipeline.py

`sales` has exactly eight retained source columns, in their original order.
Only exactly five-digit numeric stock codes are eligible for this sales table.
No helper or derived fields are written into DuckDB. Country spellings and
leading description asterisks are standardized. Positive numeric outliers are
screened per SKU; suspect numeric cells become NULL with rows retained.
"""
from __future__ import annotations

import hashlib
import io
import logging
import math
import os
import re
import sys
import time
import zipfile
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

HERE = Path(__file__).resolve().parent
CSV_NAME = "online_retail_messy.csv"
ZIP_NAME = "online_retail_messy.zip"
DB_PATH = HERE / "retail.duckdb"
REPORT_PATH = HERE / "DATA_ISSUES.md"

RAW_COLUMNS = [
    "Invoice No", "stock_code", " Description", "QTY", "Invoice Date",
    "Unit Price (£)", "Customer ID", "country", "Unnamed: 8",
]
OUTPUT_COLUMNS = RAW_COLUMNS[:-1]
MISSING = {"", "-", "?", "n/a", "na", "nan", "null", "none", "unknown"}
DESC_MISSING = MISSING | {"missing"}

# Business/service codes identified in the user's audit. They are excluded
# from this product-sales table, not silently transformed into product codes.
NON_PRODUCT_CODES = {
    "POST", "DOT", "C2", "M", "D", "S", "B", "BANK CHARGES",
    "AMAZONFEE", "CRUK", "PADS", "DCGSSGIRL", "DCGSSBOY",
}
NON_PRODUCT_DESCRIPTIONS = {
    "POSTAGE", "DOTCOM POSTAGE", "MANUAL", "CARRIAGE", "NEXT DAY CARRIAGE",
    "DISCOUNT", "SAMPLES", "BANK CHARGES", "AMAZON FEE", "CRUK COMMISSION",
    "EBAY", "CHECK", "DAMAGES", "DAMAGED",
}
DATE_FORMATS = [
    "%m/%d/%Y %I:%M:%S %p", "%m/%d/%Y %I:%M %p",
    "%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M",
    "%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M",
    "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M",
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d",
]
COUNTRY_ALIASES = {
    # United Kingdom variants explicitly requested / found in the audit.
    "uk": "United Kingdom", "u.k.": "United Kingdom", "u.k": "United Kingdom",
    "gb": "United Kingdom", "great britain": "United Kingdom",
    "england": "United Kingdom", "united kingdom": "United Kingdom",
    # Other known country aliases and abbreviations.
    "eire": "Ireland", "rsa": "South Africa",
    "españa": "Spain", "espana": "Spain",
    "fr": "France",
    "u.s.a": "United States", "u.s.a.": "United States",
    "usa": "United States", "u.s.": "United States", "us": "United States",
    "united states": "United States", "united states of america": "United States",
}

# Robust outlier policy for positive sales quantities and prices.
# Evaluate each stock code independently so expensive products / bulk sellers
# are not judged against unrelated products. Eight observations are required
# before a group is considered large enough for a statistical rule.
OUTLIER_MIN_GROUP_SIZE = 8
OUTLIER_IQR_MULTIPLIER = 1.5
QTY_ZERO_IQR_MULTIPLIER = 10.0
QTY_ZERO_IQR_ADDEND = 50.0
PRICE_ZERO_IQR_MULTIPLIER = 3.0
# The user's original audit already defines quantities >= 10,000 as extreme.
# Enforce that explicit domain rule independently of statistical group size.
QTY_HARD_OUTLIER_THRESHOLD = 10_000

logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
log = logging.getLogger("retail_pipeline")
steps: list[tuple[str, int, int, str]] = []
decisions: list[dict[str, Any]] = []


def reset_audit() -> None:
    steps.clear()
    decisions.clear()


def install_database_with_windows_lock_handling(temp_db: Path) -> Path:
    """Atomically install the finished DB, preserving it if Windows locks the target.

    DuckDB GUI tools and other processes hold file handles that prevent
    os.replace() on Windows. Retry briefly for transient OneDrive/indexer locks.
    If the destination remains locked, move the fully validated build to a
    uniquely named pending file instead of deleting it.
    """
    last_error: PermissionError | None = None
    for attempt in range(5):
        try:
            os.replace(temp_db, DB_PATH)
            return DB_PATH
        except PermissionError as exc:
            last_error = exc
            if attempt < 4:
                time.sleep(0.5)

    # The new database has already passed all schema and data assertions.
    # Preserve that finished file under a different name because the old target
    # is still open/locked and cannot safely be overwritten.
    pending_db = DB_PATH.with_name(
        f"{DB_PATH.stem}.pending-{time.strftime('%Y%m%d-%H%M%S')}-{time.time_ns() % 1_000_000:06d}{DB_PATH.suffix}"
    )
    try:
        os.replace(temp_db, pending_db)
    except OSError:
        # Keep the temp file in place if even the fallback rename is blocked.
        pending_db = temp_db

    raise SystemExit(
        "\nDATABASE WAS BUILT AND VALIDATED, BUT WINDOWS COULD NOT REPLACE retail.duckdb.\n"
        "The existing retail.duckdb is probably open in DuckDB UI / DBeaver / VS Code, "
        "or temporarily locked by OneDrive.\n"
        f"The NEW validated database has been preserved at: {pending_db}\n\n"
        "Close every application/tab connected to retail.duckdb, then run `uv run pipeline.py` again. "
        "Do not inspect the old retail.duckdb and assume it contains this run's cleaning.\n"
        f"Original Windows error: {last_error}"
    )


def step(name: str, before: int, after: int, explanation: str) -> None:
    steps.append((name, int(before), int(after), explanation))
    log.info("[%s] rows in=%d out=%d | %s", name, before, after, explanation)


def decide(column: str, problem: str, action: str, count: int, why: str, examples: str = "") -> None:
    decisions.append({
        "column": column, "problem": problem, "action": action,
        "rows": int(count), "why": why, "examples": examples,
    })
    log.info("    %-22s %-18s %8d | %s", action, column, count, problem)


def sample_rows(mask: pd.Series, source_rows: pd.Series, limit: int = 8) -> str:
    selected = source_rows.loc[mask.fillna(False)]
    return ", ".join(str(int(x)) for x in selected.head(limit).tolist())


def read_source() -> tuple[bytes, str]:
    csv_path, zip_path = HERE / CSV_NAME, HERE / ZIP_NAME
    if csv_path.exists():
        return csv_path.read_bytes(), CSV_NAME
    if zip_path.exists():
        with zipfile.ZipFile(zip_path) as archive:
            members = sorted(n for n in archive.namelist() if n.endswith(CSV_NAME) and "__MACOSX" not in n)
            if len(members) != 1:
                raise SystemExit(f"Expected exactly one {CSV_NAME} inside {ZIP_NAME}; found: {members}")
            return archive.read(members[0]), f"{ZIP_NAME}:{members[0]}"
    raise SystemExit(f"Place {CSV_NAME} or {ZIP_NAME} beside {Path(__file__).name}.")


def ingest() -> tuple[pd.DataFrame, str, str]:
    data, source_name = read_source()
    raw = pd.read_csv(
        io.BytesIO(data), dtype=str, keep_default_na=False, skip_blank_lines=False,
        encoding="utf-8-sig", on_bad_lines="error",
    )
    if list(raw.columns) != RAW_COLUMNS:
        raise SystemExit(f"Unexpected headers/order.\nExpected: {RAW_COLUMNS}\nReceived: {list(raw.columns)}")
    digest = hashlib.sha256(data).hexdigest()
    step("ingest", len(raw), len(raw), f"read {source_name}; SHA-256={digest}")
    raw.insert(0, "__source_row", range(2, len(raw) + 2))
    return raw, digest, source_name


def profile_raw(raw: pd.DataFrame) -> list[tuple[str, int, int, int, int]]:
    result = []
    for col in RAW_COLUMNS:
        s = raw[col].astype(str)
        stripped = s.str.strip()
        tokens = DESC_MISSING if col == " Description" else MISSING
        if col == "Customer ID":
            tokens = tokens | {"0", "0.0"}
        blanks = int(stripped.eq("").sum())
        placeholders = int((stripped.ne("") & stripped.str.casefold().isin(tokens - {""})).sum())
        spaces = int(s.ne(stripped).sum())
        result.append((col, blanks, placeholders, spaces, int(s.nunique(dropna=False))))
    step("profile", len(raw), len(raw), "read-only source profile")
    return result


def remove_obvious_junk(df: pd.DataFrame) -> pd.DataFrame:
    n = len(df)
    stripped = df[RAW_COLUMNS].apply(lambda c: c.astype(str).str.strip())
    blank = stripped.eq("").all(axis=1)
    matches = pd.DataFrame({c: stripped[c].str.casefold().eq(c.strip().casefold()) for c in RAW_COLUMNS}, index=df.index)
    repeated_header = matches.all(axis=1) & ~blank
    partial_header = matches.any(axis=1) & ~repeated_header & ~blank
    decide("all columns", "Repeated full header rows", "drop rows", int(repeated_header.sum()),
           "A row repeating all nine source headers is not a transaction.", sample_rows(repeated_header, df["__source_row"]))
    decide("all columns", "Completely blank rows", "drop rows", int(blank.sum()),
           "All nine source fields are empty; the row has no transaction information.", sample_rows(blank, df["__source_row"]))
    decide("all columns", "Partial header-like rows", "keep; flag", int(partial_header.sum()),
           "Only some fields resemble headers; that is insufficient evidence to delete the row.", sample_rows(partial_header, df["__source_row"]))
    out = df.loc[~(blank | repeated_header)].copy()
    step("remove_obvious_junk", n, len(out), f"removed {int(blank.sum())} blank and {int(repeated_header.sum())} full-header rows")
    return out


def remove_exact_duplicates(df: pd.DataFrame) -> pd.DataFrame:
    n = len(df)
    dup = df.duplicated(subset=RAW_COLUMNS, keep="first")
    decide("all source columns", "Exact duplicate source rows", "drop exact duplicates", int(dup.sum()),
           "Rows are identical across all nine raw fields. Keeping exact repeated exports would double-count records; first occurrence is kept. Identical separate scans cannot be distinguished without a line ID.", sample_rows(dup, df["__source_row"]))
    out = df.loc[~dup].copy()
    step("remove_exact_duplicates", n, len(out), f"removed {int(dup.sum())} exact copies")
    return out


def drop_extra_column(df: pd.DataFrame) -> pd.DataFrame:
    v = df["Unnamed: 8"].astype(str).str.strip()
    populated = v.ne("") & ~v.str.casefold().isin(MISSING - {""})
    top = v.loc[populated].value_counts().head(10)
    summary = "; ".join(f"{k!r}: {n}" for k, n in top.items())
    decide("Unnamed: 8", "Unwanted unnamed export column", "drop column", int(populated.sum()),
           "It is not one of the eight retail fields. Its stray values are reported but are not moved into another field. " + (summary or "No populated values."), sample_rows(populated, df["__source_row"]))
    out = df.drop(columns=["Unnamed: 8"]).copy()
    if [c for c in out.columns if c != "__source_row"] != OUTPUT_COLUMNS:
        raise RuntimeError("The retained source schema is not exactly the expected eight columns.")
    step("drop_extra_column", len(df), len(out), "dropped Unnamed: 8; retained eight named fields")
    return out


def clean_text(series: pd.Series, tokens: set[str] = MISSING) -> pd.Series:
    values = []
    for value in series.tolist():
        text = "" if value is None or pd.isna(value) else str(value).strip()
        values.append(None if text.casefold() in tokens else text)
    return pd.Series(values, index=series.index, dtype=object)


QTY_RE = re.compile(r"^(?P<number>[+-]?\d+)(?P<decimal>\.0+)?\s*(?P<suffix>x|pcs?|units?)?$", re.I)


def parse_quantity(value: Any) -> tuple[int | None, str]:
    text = "" if value is None or pd.isna(value) else str(value).strip()
    if text.casefold() in MISSING:
        return None, "missing"
    match = QTY_RE.fullmatch(text)
    if not match:
        return None, "invalid"
    try:
        number = int(match.group("number"))
    except ValueError:
        return None, "invalid"
    if not -(2**63) <= number <= 2**63 - 1:
        return None, "out_of_range"
    return number, "suffix" if match.group("suffix") else ("whole_decimal" if match.group("decimal") else "integer")


def valid_grouped_integer(value: str, sep: str) -> bool:
    parts = value.split(sep)
    return len(parts) >= 2 and parts[0].isdigit() and 1 <= len(parts[0]) <= 3 and all(p.isdigit() and len(p) == 3 for p in parts[1:])


def parse_price(value: Any) -> tuple[Decimal | None, str]:
    text = "" if value is None or pd.isna(value) else str(value).strip()
    if text.casefold() in MISSING:
        return None, "missing"
    text = text.replace("£", "").replace(" ", "")
    negative_parens = text.startswith("(") and text.endswith(")")
    if negative_parens:
        text = text[1:-1]
    elif "(" in text or ")" in text:
        return None, "invalid"
    sign = ""
    if text.startswith(("-", "+")):
        sign, text = text[0], text[1:]
    if negative_parens:
        if sign == "-":
            return None, "invalid"
        sign = "-"
    if not text or not re.fullmatch(r"[0-9.,]+", text):
        return None, "invalid"
    if "," in text and "." in text:
        dec_sep = "," if text.rfind(",") > text.rfind(".") else "."
        thousands = "." if dec_sep == "," else ","
        integer, fraction = text.rsplit(dec_sep, 1)
        if not fraction.isdigit() or not 1 <= len(fraction) <= 6 or not valid_grouped_integer(integer, thousands):
            return None, "invalid"
        normalized = integer.replace(thousands, "") + "." + fraction
    elif "," in text:
        if text.count(",") > 1:
            if not valid_grouped_integer(text, ","):
                return None, "invalid"
            normalized = text.replace(",", "")
        else:
            integer, fraction = text.split(",", 1)
            if not integer.isdigit() or not fraction.isdigit():
                return None, "invalid"
            if len(fraction) in (1, 2):
                normalized = integer + "." + fraction
            elif len(fraction) == 3 and 1 <= len(integer) <= 3:
                return None, "ambiguous_separator"
            else:
                return None, "invalid"
    elif "." in text:
        if text.count(".") > 1:
            if not valid_grouped_integer(text, "."):
                return None, "invalid"
            normalized = text.replace(".", "")
        else:
            integer, fraction = text.split(".", 1)
            if not integer.isdigit() or not fraction.isdigit() or not 1 <= len(fraction) <= 6:
                return None, "invalid"
            normalized = integer + "." + fraction
    else:
        normalized = text
    try:
        amount = Decimal(sign + normalized)
    except InvalidOperation:
        return None, "invalid"
    if amount.copy_abs() >= Decimal("1000000000000") or max(0, -amount.as_tuple().exponent) > 6:
        return None, "out_of_range"
    return amount, "parsed"


def parse_dates(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    src = series.astype("string").str.strip()
    missing = src.str.casefold().isin(MISSING)
    parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    fmt_used = pd.Series(-1, index=series.index, dtype="int64")
    for i, fmt in enumerate(DATE_FORMATS):
        values = pd.to_datetime(src, format=fmt, errors="coerce")
        use = parsed.isna() & values.notna() & ~missing
        parsed.loc[use] = values.loc[use]
        fmt_used.loc[use] = i
    return parsed, fmt_used


def canonical_country(value: Any) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if text.casefold() in MISSING:
        return None
    return COUNTRY_ALIASES.get(text.casefold(), text.title())


def is_non_product_code(stock: pd.Series) -> pd.Series:
    exact = stock.isin(NON_PRODUCT_CODES) | stock.fillna("").str.startswith("GIFT_")
    dcgs_digits = stock.fillna("").str.extract(r"^DCGS(\d{4})$", expand=False)
    dcgs_num = pd.to_numeric(dcgs_digits, errors="coerce")
    return exact | dcgs_num.between(3, 76).fillna(False)


def clean_values(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    n = len(out)
    src_rows = out["__source_row"]

    # Trim outer spaces on every retained field.
    for col in OUTPUT_COLUMNS:
        before = out[col].astype(str)
        after = before.str.strip()
        changed = before.ne(after)
        decide(col, "Leading/trailing whitespace", "trim", int(changed.sum()),
               "Outer whitespace is formatting noise and interferes with matching identical labels and IDs.", sample_rows(changed, src_rows))
        out[col] = after

    # Invoice numbers retain C/A prefixes until the explicit sales filter removes those event types.
    inv_raw = clean_text(out["Invoice No"])
    invoice = inv_raw.map(lambda v: v.upper() if isinstance(v, str) else None)
    changed = inv_raw.notna() & inv_raw.ne(invoice)
    decide("Invoice No", "Lowercase invoice ID characters", "uppercase", int(changed.sum()),
           "Invoice IDs are case-insensitive labels. C/A prefixes are retained for correct classification before excluding non-sale events.", sample_rows(changed, src_rows))
    out["Invoice No"] = invoice

    # Stock codes uppercase; only five-digit numeric stock codes are eligible for sales.
    code_raw = clean_text(out["stock_code"])
    code = code_raw.map(lambda v: v.upper() if isinstance(v, str) else None)
    changed = code_raw.notna() & code_raw.ne(code)
    decide("stock_code", "Lowercase stock-code variants", "uppercase", int(changed.sum()),
           "Stock-code case is not semantically meaningful; uppercase prevents case-only duplicates.", sample_rows(changed, src_rows))
    out["stock_code"] = code
    sku_suffix = code.fillna("").str.fullmatch(r"\d{5}[A-Z]+")
    decide("stock_code", "Five-digit codes with alphabetic suffixes", "exclude rows in sales filter", int(sku_suffix.sum()),
           "The requested sales table follows a strict stock-code contract: only exactly five numeric digits are eligible. Codes such as 84596L, 84510A, 16161G, 84711B, and 15056P are excluded as rows. Their suffixes are NOT stripped because that could merge different products into a misleading base code.", sample_rows(sku_suffix, src_rows))

    # Description: remove leading asterisk markers, collapse whitespace, uppercase.
    desc_raw = clean_text(out[" Description"], DESC_MISSING)
    desc_without_star = desc_raw.str.replace(r"^\*+\s*", "", regex=True)
    star_prefix = desc_raw.notna() & desc_raw.ne(desc_without_star)
    decide(" Description", "Leading asterisk marker(s)", "remove leading asterisk(s)", int(star_prefix.sum()),
           "Asterisks at the very start are formatting/bullet markers, not part of the product name. Only leading asterisks are removed; internal asterisks are preserved.", sample_rows(star_prefix, src_rows))
    # Removing a marker can leave an empty string; treat that as a missing description.
    desc_without_star = desc_without_star.mask(desc_without_star.eq(""), None)
    desc_spaced = desc_without_star.str.replace(r"\s+", " ", regex=True)
    spacing = desc_without_star.notna() & desc_without_star.ne(desc_spaced)
    decide(" Description", "Repeated internal whitespace", "collapse spaces", int(spacing.sum()),
           "Repeated spaces, tabs, and line breaks do not change a product label.", sample_rows(spacing, src_rows))
    desc_upper = desc_spaced.str.upper()
    case_change = desc_spaced.notna() & desc_spaced.ne(desc_upper)
    decide(" Description", "Lowercase/mixed-case description", "uppercase", int(case_change.sum()),
           "The source catalogue convention is predominantly uppercase; changing case standardizes labels without changing wording.", sample_rows(case_change, src_rows))
    out[" Description"] = desc_upper.astype(object)
    missing_desc = pd.Series(out[" Description"], index=out.index).isna()
    decide(" Description", "Blank/?/missing placeholder", "set NULL", int(missing_desc.sum()),
           "A placeholder is not a product description. NULL is more accurate than pretending it is a real label.", sample_rows(missing_desc, src_rows))

    # Quantity parsing: parse suffixes and integer-formatted decimals but preserve sign until filtering.
    qty_parsed = [parse_quantity(v) for v in out["QTY"]]
    out["QTY"] = pd.Series([v for v, _ in qty_parsed], index=out.index, dtype="Int64")
    qty_status = pd.Series([s for _, s in qty_parsed], index=out.index)
    for status, problem, explanation in [
        ("suffix", "Quantity suffix x/pcs/units", "The suffix is a display unit; the integer count is unchanged."),
        ("whole_decimal", "Quantity written as .0", "A value such as 12.0 is exactly integer 12."),
    ]:
        mask = qty_status.eq(status)
        decide("QTY", problem, "normalize to integer", int(mask.sum()), explanation, sample_rows(mask, src_rows))
    invalid_qty = qty_status.isin({"missing", "invalid", "out_of_range"})
    decide("QTY", "Missing/invalid quantity", "set NULL; retain row unless sales filter applies", int(invalid_qty.sum()),
           "No reliable integer can be inferred; guessing or rounding would invent units.", sample_rows(invalid_qty, src_rows))

    # Price parsing uses Decimal and SQL casts to a deliberately wide DECIMAL.
    price_raw = out["Unit Price (£)"].astype(str).str.strip()
    price_parsed = [parse_price(v) for v in price_raw]
    out["Unit Price (£)"] = pd.Series([v for v, _ in price_parsed], index=out.index, dtype=object)
    price_status = pd.Series([s for _, s in price_parsed], index=out.index)
    pound = price_raw.str.contains("£", regex=False) & price_status.eq("parsed")
    decide("Unit Price (£)", "Pound symbol inside value", "remove redundant symbol", int(pound.sum()),
           "The header already states GBP; removing the symbol leaves the amount unchanged.", sample_rows(pound, src_rows))
    comma = price_raw.str.contains(",", regex=False) & ~price_raw.str.contains(".", regex=False) & price_status.eq("parsed")
    decide("Unit Price (£)", "Decimal comma notation", "normalize decimal separator", int(comma.sum()),
           "Examples such as 0,85 and 4,95 clearly use comma as decimal mark.", sample_rows(comma, src_rows))
    ambiguous = price_status.eq("ambiguous_separator")
    decide("Unit Price (£)", "Ambiguous comma-only value", "set NULL; review", int(ambiguous.sum()),
           "A value such as 1,234 can be a decimal or a thousands-formatted integer; no guess is made.", sample_rows(ambiguous, src_rows))
    bad_price = price_status.isin({"missing", "invalid", "out_of_range"})
    decide("Unit Price (£)", "Missing/invalid/unrepresentable price", "set NULL", int(bad_price.sum()),
           "No safe numeric price can be read, so revenue is not invented.", sample_rows(bad_price, src_rows))

    # Customer IDs: normalize CUST-<digits> and spreadsheet .0 forms.
    cust_raw = clean_text(out["Customer ID"])
    customer = cust_raw.copy()
    prefixed = customer.astype("string").str.upper().str.startswith("CUST-", na=False)
    customer.loc[prefixed] = customer.loc[prefixed].str.replace(r"^CUST-", "", regex=True, case=False)
    decimal_id = customer.str.fullmatch(r"\d+\.0+", na=False)
    customer.loc[decimal_id] = customer.loc[decimal_id].str.replace(r"\.0+$", "", regex=True)
    zero_id = customer.str.fullmatch(r"0+", na=False)
    customer.loc[zero_id] = None
    decide("Customer ID", "CUST- prefix", "strip CUST- prefix", int(prefixed.sum()),
           "CUST-16271 becomes 16271. The namespace prefix is removed while the suffix is preserved as the customer key; non-numeric suffixes remain text and are flagged.", sample_rows(prefixed, src_rows))
    decide("Customer ID", "Numeric customer ID with .0", "remove .0", int(decimal_id.sum()),
           "A trailing .0 is a spreadsheet formatting artifact; the customer key is an integer identifier, not a decimal measurement.", sample_rows(decimal_id, src_rows))
    missing_cust = customer.isna()
    decide("Customer ID", "Missing/placeholder/zero customer ID", "set NULL", int(missing_cust.sum()),
           "Blank, N/A, NULL, unknown, and zero do not identify a customer. The transaction is kept.", sample_rows(missing_cust, src_rows))
    other_text_id = customer.notna() & ~customer.astype("string").str.fullmatch(r"\d+", na=False)
    decide("Customer ID", "Other non-numeric customer IDs", "retain as text; flag", int(other_text_id.sum()),
           "Only CUST- followed by digits has a proven numeric mapping. Other IDs may be valid external keys and are not guessed or destroyed.", sample_rows(other_text_id, src_rows))
    out["Customer ID"] = customer.astype(object)

    # Dates: explicit formats, no imputation from other invoice lines.
    date_raw = out["Invoice Date"].astype("string").str.strip()
    dates, format_used = parse_dates(date_raw)
    out["Invoice Date"] = dates
    alt = format_used.gt(0)
    missing_date = date_raw.str.casefold().isin(MISSING)
    bad_date = ~missing_date & dates.isna()
    decide("Invoice Date", "Alternative recognized date formats", "parse to TIMESTAMP", int(alt.sum()),
           "Slash 12-hour/24-hour, European dot, and ISO formats are parsed explicitly without locale guessing.", sample_rows(alt, src_rows))
    decide("Invoice Date", "Missing or unrecognized date", "set NULL", int((missing_date | bad_date).sum()),
           "A date is not copied from a different invoice line because that could hide conflicting timestamps.", sample_rows(missing_date | bad_date, src_rows))

    # Canonical geography: England -> United Kingdom is explicitly required.
    country_raw = clean_text(out["country"])
    country = country_raw.map(canonical_country)
    country_changed = country_raw.notna() & country_raw.ne(country)
    decide("country", "Country aliases/case variants including England", "canonicalize", int(country_changed.sum()),
           "England, UK, U.K., GB, Great Britain -> United Kingdom; EIRE -> Ireland; RSA -> South Africa. Other country names are title-cased. Channel Islands stays distinct.", sample_rows(country_changed, src_rows))
    out["country"] = country

    unspecified = out["country"].astype("string").str.casefold().eq("unspecified").fillna(False)
    decide("country", "Country explicitly recorded as Unspecified", "retain; flag", int(unspecified.sum()),
           "The source does not provide a usable country. Replacing it with a guessed location would invent data.", sample_rows(unspecified, src_rows))

    extreme_qty = out["QTY"].abs().ge(10_000).fillna(False)
    decide("QTY", "Extreme absolute quantity (>= 10,000)", "retain positive values; flag", int(extreme_qty.sum()),
           "An unusually large positive order may be genuine. It is flagged for review but not removed on size alone; negative values are separately excluded from the sales table.", sample_rows(extreme_qty, src_rows))

    zero_price = pd.Series([isinstance(v, Decimal) and v == 0 for v in out["Unit Price (£)"]], index=out.index)
    decide("Unit Price (£)", "Zero unit price", "retain; flag", int(zero_price.sum()),
           "A zero price can represent a free item, promotion, or sample. It is not automatically an error; known sample/operational description rows are excluded separately.", sample_rows(zero_price, src_rows))

    # Cross-field consistency checks are reported but do not overwrite fields.
    for col, label in (("Invoice Date", "multiple timestamps"), ("country", "multiple countries")):
        per_invoice = out.groupby("Invoice No", dropna=True)[col].nunique(dropna=True)
        conflicting_invoices = per_invoice[per_invoice.gt(1)].index
        conflict_mask = out["Invoice No"].isin(conflicting_invoices)
        decide(col, f"Invoice contains {label}", "retain; flag", int(conflict_mask.sum()),
               "The source has conflicting values within an invoice. No arbitrary majority value is substituted.", sample_rows(conflict_mask, src_rows))

    customers_with_multiple_countries = (
        out.dropna(subset=["Customer ID"]).groupby("Customer ID")["country"].nunique(dropna=True)
    )
    multi_country_ids = customers_with_multiple_countries[customers_with_multiple_countries.gt(1)].index
    multi_country_customer = out["Customer ID"].isin(multi_country_ids)
    decide("country", "Customer appears under multiple countries", "retain; flag", int(multi_country_customer.sum()),
           "A customer may use multiple delivery addresses or the data may be inconsistent. No single country is selected automatically.", sample_rows(multi_country_customer, src_rows))

    descriptions_per_code = (
        out.dropna(subset=["stock_code", " Description"]).groupby("stock_code")[" Description"].nunique()
    )
    codes_with_multiple_descriptions = descriptions_per_code[descriptions_per_code.gt(1)].index
    multi_description = out["stock_code"].isin(codes_with_multiple_descriptions)
    decide(" Description", "Stock code appears with multiple descriptions", "retain; flag", int(multi_description.sum()),
           "This may reflect typos, product renaming, or line-specific notes. Replacing every description with a majority label would erase source information.", sample_rows(multi_description, src_rows))

    step("clean_values", n, len(out), "standardized values; sales-only row exclusions happen next")
    return out


def filter_sales_rows(df: pd.DataFrame) -> pd.DataFrame:
    """Keep positive merchandise sales, not returns/fees/accounting events."""
    n = len(df)
    invoice = df["Invoice No"].fillna("")
    stock = df["stock_code"]
    desc = df[" Description"].fillna("").astype("string").str.upper()
    qty = df["QTY"]
    price = df["Unit Price (£)"]

    cancellation = invoice.str.startswith("C")
    accounting = invoice.str.startswith("A")
    non_product_code = stock.isin(NON_PRODUCT_CODES) | stock.fillna("").str.startswith("GIFT_")
    dcgs_digits = stock.fillna("").str.extract(r"^DCGS(\d{4})$", expand=False)
    dcgs_number = pd.to_numeric(dcgs_digits, errors="coerce")
    non_product_code |= dcgs_number.between(3, 76).fillna(False)

    # Strict product-SKU contract: keep exactly five numeric digits only.
    # Do not strip suffixes: 84596L -> 84596 would invent a mapping and may
    # merge two distinct product identifiers. The entire row is excluded.
    valid_five_digit_code = stock.fillna("").str.fullmatch(r"\d{5}")
    invalid_stock_code = ~valid_five_digit_code

    operational_desc = desc.isin(NON_PRODUCT_DESCRIPTIONS)
    operational_desc |= desc.str.match(r"^(?:CHECK|DAMAG(?:ED|ES))\b", na=False)
    negative_qty = qty.lt(0).fillna(False)
    zero_qty = qty.eq(0).fillna(False)
    negative_price = pd.Series([isinstance(v, Decimal) and v < 0 for v in price], index=df.index)

    rules = [
        ("Invoice No", "C-prefixed cancellation/credit-note invoices", cancellation,
         "Cancellation/credit-note transactions are not completed sales. C560608/C560649 and all C-prefixed invoice rows are excluded. Preserve the raw data or build a separate returns table for refund/net-sales analysis."),
        ("Invoice No", "A-prefixed accounting-adjustment invoices", accounting,
         "Accounting adjustments are not ordinary merchandise sales and are excluded from the sales-only table."),
        ("stock_code", "Service/fee/manual/voucher/catalog stock codes", non_product_code,
         "POST, DOT, C2, M, D, S, B, bank/fee codes, gift vouchers, PADS and audited DCGS codes are operational/non-merchandise lines, so they are excluded from product sales."),
        ("stock_code", "Stock code is not exactly five numeric digits", invalid_stock_code,
         "Only the audited five-digit numeric stock-code format is eligible for this sales table. All suffixed codes (including 84596L, 84510A, 16161G, 84711B and 15056P), other non-five-digit codes, and missing stock codes are excluded as rows. Suffixes are not stripped because that would merge potentially distinct identifiers."),
        (" Description", "Operational descriptions such as MANUAL/POSTAGE/DAMAGES", operational_desc,
         "MANUAL, postage, carriage, discounts, samples, fees, eBay, check and damage notes are operational entries rather than product descriptions, so their rows are excluded from product sales."),
        ("QTY", "Negative quantities", negative_qty,
         "Negative quantities are returns, cancellations, corrections or possible sign errors. abs() would turn a return into a positive sale. Rows are excluded instead of changing the sign; retain raw data/separate returns table for net accounting."),
        ("QTY", "Zero quantities", zero_qty,
         "A zero-unit row is not a sale of merchandise and is excluded from the positive-sales dataset."),
        ("Unit Price (£)", "Negative unit prices", negative_price,
         "Negative prices are credits/refunds/accounting corrections, not ordinary sales. They are excluded rather than converted to positive prices."),
    ]
    masks = []
    for col, problem, mask, why in rules:
        mask = mask.fillna(False)
        masks.append(mask)
        decide(col, problem, "exclude rows", int(mask.sum()), why, sample_rows(mask, df["__source_row"]))

    excluded = pd.Series(False, index=df.index)
    for mask in masks:
        excluded |= mask
    out = df.loc[~excluded].copy()

    # Fail before database creation if any non-five-digit code escaped filtering.
    remaining_stock = out["stock_code"].fillna("").astype("string")
    bad_stock = ~remaining_stock.str.fullmatch(r"\d{5}").fillna(False)
    if bad_stock.any():
        raise RuntimeError(
            "Stock-code filter failed; non-five-digit stock codes remain: "
            + repr(remaining_stock.loc[bad_stock].head(10).tolist())
        )

    step("filter_to_sales", n, len(out), f"excluded {int(excluded.sum())} unique rows; only exactly five-digit numeric stock codes remain; individual rule counts can overlap")
    return out


def _grouped_log_iqr_outliers(
    values: pd.Series,
    groups: pd.Series,
    *,
    metric: str,
) -> tuple[pd.Series, pd.Series]:
    """Return (outlier_mask, insufficient_group_mask) for positive numeric values.

    Uses Tukey 1.5*IQR fences on log-transformed values within each stock code.
    Log scaling reduces the influence of the highly right-skewed retail quantity
    and price distributions. If a group's IQR is zero, use a conservative
    median-multiple fallback rather than treating every non-median value as an
    outlier. Quantity is upper-tail only; price is two-sided.
    """
    numeric = pd.to_numeric(values, errors="coerce").astype("float64")
    valid = numeric.notna() & numeric.gt(0) & groups.notna()
    outliers = pd.Series(False, index=values.index, dtype=bool)
    insufficient = pd.Series(False, index=values.index, dtype=bool)
    if not valid.any():
        return outliers, insufficient

    subset = numeric.loc[valid]
    group_keys = groups.loc[valid]
    transformed = subset.map(lambda x: math.log1p(x) if metric == "QTY" else math.log(x))
    grouped = transformed.groupby(group_keys, sort=False)
    counts = grouped.transform("size")
    q1 = grouped.transform(lambda x: x.quantile(0.25))
    q3 = grouped.transform(lambda x: x.quantile(0.75))
    median_raw = subset.groupby(group_keys, sort=False).transform("median")
    iqr = q3 - q1
    enough = counts.ge(OUTLIER_MIN_GROUP_SIZE)
    has_spread = iqr.gt(1e-12)

    if metric == "QTY":
        upper_fence = q3 + OUTLIER_IQR_MULTIPLIER * iqr
        iqr_outlier = transformed.gt(upper_fence)
        zero_iqr_limit = pd.concat(
            [median_raw * QTY_ZERO_IQR_MULTIPLIER,
             median_raw + QTY_ZERO_IQR_ADDEND], axis=1
        ).max(axis=1)
        fallback_outlier = subset.gt(zero_iqr_limit)
        local_outlier = enough & (iqr_outlier.where(has_spread, fallback_outlier))
    elif metric == "Unit Price (£)":
        lower_fence = q1 - OUTLIER_IQR_MULTIPLIER * iqr
        upper_fence = q3 + OUTLIER_IQR_MULTIPLIER * iqr
        iqr_outlier = transformed.lt(lower_fence) | transformed.gt(upper_fence)
        fallback_outlier = (
            subset.lt(median_raw / PRICE_ZERO_IQR_MULTIPLIER)
            | subset.gt(median_raw * PRICE_ZERO_IQR_MULTIPLIER)
        )
        local_outlier = enough & (iqr_outlier.where(has_spread, fallback_outlier))
    else:
        raise ValueError(f"Unsupported outlier metric: {metric}")

    outliers.loc[local_outlier.index] = local_outlier.fillna(False).astype(bool)
    insufficient.loc[counts.index] = counts.lt(OUTLIER_MIN_GROUP_SIZE)
    return outliers, insufficient


def treat_numeric_outliers(df: pd.DataFrame) -> pd.DataFrame:
    """Null extreme numeric cells while retaining the rest of each transaction.

    QTY has two independent checks:
      1. A hard domain threshold at 10,000 units, taken from the supplied audit.
         This catches 80,999 even if its stock-code group is small or dispersed.
      2. A per-SKU log-IQR rule for less extreme but statistically unusual values.

    Unit price keeps a per-SKU, two-sided log-IQR rule. No outlier is capped or
    replaced with a guessed value: only the questionable numeric cell becomes
    NULL and the transaction row is preserved for review.
    """
    out = df.copy()
    n = len(out)
    source_rows = out["__source_row"]

    # Quantity: deterministic business threshold first, then statistical rule.
    qty_numeric = pd.to_numeric(out["QTY"], errors="coerce")
    qty_hard_outlier = qty_numeric.ge(QTY_HARD_OUTLIER_THRESHOLD).fillna(False)
    decide(
        "QTY",
        f"Hard extreme quantity threshold (>= {QTY_HARD_OUTLIER_THRESHOLD:,})",
        "set QTY to NULL; keep row",
        int(qty_hard_outlier.sum()),
        (f"The supplied audit explicitly identifies quantities of 10,000 or more as extreme. "
         f"This hard rule is independent of SKU group size and distribution, so a value such as 80,999 "
         f"cannot escape because its product has fewer than {OUTLIER_MIN_GROUP_SIZE} observations "
         "or a wide IQR. The row is retained, but the unsupported quantity is not used in numerical analysis."),
        sample_rows(qty_hard_outlier, source_rows),
    )

    # Remove hard-outlier values from the reference distribution so that a
    # value like 80,999 cannot inflate Q3/IQR and mask itself or other anomalies.
    qty_reference = qty_numeric.mask(qty_hard_outlier)
    qty_statistical_outlier, qty_not_assessed = _grouped_log_iqr_outliers(
        qty_reference, out["stock_code"], metric="QTY"
    )
    qty_statistical_outlier = qty_statistical_outlier & ~qty_hard_outlier
    qty_outlier = qty_hard_outlier | qty_statistical_outlier
    qty_not_assessed = qty_not_assessed & ~qty_hard_outlier

    decide(
        "QTY",
        "Additional high quantity outliers within the same stock code",
        "set QTY to NULL; keep row",
        int(qty_statistical_outlier.sum()),
        (f"After applying the hard 10,000-unit rule, remaining positive quantities are assessed with "
         f"an upper Tukey fence (Q3 + {OUTLIER_IQR_MULTIPLIER}*IQR) on log1p(QTY), per stock code, "
         f"when at least {OUTLIER_MIN_GROUP_SIZE} usable observations exist. If IQR is zero, values "
         f"above max(10× group median, median + 50) are flagged. The quantity becomes NULL rather "
         "than being capped or replaced with an invented value."),
        sample_rows(qty_statistical_outlier, source_rows),
    )
    decide(
        "QTY",
        f"Quantity groups too small for statistical assessment (<{OUTLIER_MIN_GROUP_SIZE})",
        "keep unchanged unless hard threshold applies",
        int(qty_not_assessed.sum()),
        ("The per-SKU statistical rule is not reliable for small groups. These values are not "
         "statistically classified; however, the independent hard threshold of 10,000 still applies "
         "to every row regardless of group size."),
    )
    if qty_outlier.any():
        out.loc[qty_outlier, "QTY"] = pd.NA

    # Unit price: within-SKU distribution protects expensive products from being
    # compared against unrelated low-priced products.
    price_numeric = out["Unit Price (£)"].map(
        lambda value: float(value) if isinstance(value, Decimal) else None
    )
    price_numeric = pd.Series(price_numeric, index=out.index, dtype="float64")
    price_outlier, price_not_assessed = _grouped_log_iqr_outliers(
        price_numeric, out["stock_code"], metric="Unit Price (£)"
    )
    decide(
        "Unit Price (£)",
        "Low/high price outliers within the same stock code",
        "set price to NULL; keep row",
        int(price_outlier.sum()),
        (f"Detected with two-sided Tukey fences (Q1 - {OUTLIER_IQR_MULTIPLIER}*IQR, "
         f"Q3 + {OUTLIER_IQR_MULTIPLIER}*IQR) on log(price), calculated per stock code only "
         f"when the code has at least {OUTLIER_MIN_GROUP_SIZE} positive observations. If IQR is "
         f"zero, values below median/{PRICE_ZERO_IQR_MULTIPLIER} or above median×{PRICE_ZERO_IQR_MULTIPLIER} "
         "are flagged. The row is retained; only the suspect amount becomes NULL."),
        sample_rows(price_outlier, source_rows),
    )
    decide(
        "Unit Price (£)",
        f"Price groups too small for statistical assessment (<{OUTLIER_MIN_GROUP_SIZE})",
        "keep unchanged",
        int(price_not_assessed.sum()),
        "A small stock-code sample does not provide a reliable price distribution. These values are "
        "not statistically classified and are left unchanged rather than guessed.",
    )
    if price_outlier.any():
        out.loc[price_outlier, "Unit Price (£)"] = None

    step(
        "treat_numeric_outliers",
        n,
        len(out),
        (f"set {int(qty_hard_outlier.sum())} hard-limit QTY cells (>= {QTY_HARD_OUTLIER_THRESHOLD:,}), "
         f"{int(qty_statistical_outlier.sum())} additional statistical QTY cells, and "
         f"{int(price_outlier.sum())} price cells to NULL; retained all transaction rows"),
    )
    return out


def load_to_duckdb(df: pd.DataFrame) -> int:
    expected_types = {
        "Invoice No": "VARCHAR", "stock_code": "VARCHAR", " Description": "VARCHAR",
        "QTY": "BIGINT", "Invoice Date": "TIMESTAMP", "Unit Price (£)": "DECIMAL(18,6)",
        "Customer ID": "VARCHAR", "country": "VARCHAR",
    }
    retained = [c for c in df.columns if c != "__source_row"]
    if retained != OUTPUT_COLUMNS:
        raise RuntimeError(f"Expected exactly eight columns {OUTPUT_COLUMNS}; received {retained}")

    # Use text in the registered frame, then explicit SQL casts. This prevents
    # DuckDB from inferring a narrow DECIMAL from an early pandas object batch.
    db_df = df.copy()
    db_df["Unit Price (£)"] = db_df["Unit Price (£)"].map(
        lambda v: None if v is None or pd.isna(v) else format(v, "f")
    )
    select_sql = ",\n            ".join([
        '"Invoice No"::VARCHAR AS "Invoice No"',
        '"stock_code"::VARCHAR AS "stock_code"',
        '" Description"::VARCHAR AS " Description"',
        '"QTY"::BIGINT AS "QTY"',
        '"Invoice Date"::TIMESTAMP AS "Invoice Date"',
        '"Unit Price (£)"::DECIMAL(18,6) AS "Unit Price (£)"',
        '"Customer ID"::VARCHAR AS "Customer ID"',
        '"country"::VARCHAR AS "country"',
    ])

    temp_db = DB_PATH.with_name(DB_PATH.stem + ".tmp.duckdb")
    temp_db.unlink(missing_ok=True)
    con = None
    try:
        con = duckdb.connect(str(temp_db))
        con.register("clean_df", db_df)
        con.execute(
            "CREATE TABLE sales AS SELECT " + select_sql +
            ' FROM clean_df ORDER BY "__source_row"'
        )
        info = con.execute("PRAGMA table_info('sales')").fetchall()
        actual_columns = [row[1] for row in info]
        actual_types = {row[1]: row[2] for row in info}
        if actual_columns != OUTPUT_COLUMNS:
            raise RuntimeError(f"Output schema error: expected {OUTPUT_COLUMNS}; got {actual_columns}")
        for col, expected in expected_types.items():
            if actual_types.get(col) != expected:
                raise RuntimeError(f"Type error for {col}: expected {expected}, got {actual_types.get(col)}")
        row_count = int(con.execute("SELECT count(*) FROM sales").fetchone()[0])
        if row_count != len(df):
            raise RuntimeError(f"Row-count mismatch: dataframe={len(df)}, DuckDB={row_count}")

        # Fail the build if any of the exact patterns the user complained about remain.
        assertions = {
            "C/A invoice IDs": 'SELECT count(*) FROM sales WHERE "Invoice No" LIKE \'C%\' OR "Invoice No" LIKE \'A%\'',
            "negative quantities": 'SELECT count(*) FROM sales WHERE "QTY" < 0',
            "zero quantities": 'SELECT count(*) FROM sales WHERE "QTY" = 0',
            "QTY at/above hard outlier threshold": f'SELECT count(*) FROM sales WHERE "QTY" >= {QTY_HARD_OUTLIER_THRESHOLD}',
            "negative unit prices": 'SELECT count(*) FROM sales WHERE "Unit Price (£)" < 0',
            "non-product codes": """SELECT count(*) FROM sales WHERE upper(stock_code) IN
                ('POST','DOT','C2','M','D','S','B','BANK CHARGES','AMAZONFEE','CRUK','PADS','DCGSSGIRL','DCGSSBOY')
                OR upper(stock_code) LIKE 'GIFT_%'
                OR (regexp_matches(upper(stock_code), '^DCGS[0-9]{4}$')
                    AND try_cast(substr(upper(stock_code), 5, 4) AS INTEGER) BETWEEN 3 AND 76)""",
            "operational descriptions": """SELECT count(*) FROM sales WHERE upper(trim(" Description")) IN
                ('MANUAL','POSTAGE','DOTCOM POSTAGE','CARRIAGE','NEXT DAY CARRIAGE','DISCOUNT','SAMPLES',
                 'BANK CHARGES','AMAZON FEE','CRUK COMMISSION','EBAY','CHECK','DAMAGES','DAMAGED')
                OR regexp_matches(upper(trim(" Description")), '^(CHECK|DAMAG(ED|ES))([[:space:]]|$)')""",
            "unmapped country aliases": "SELECT count(*) FROM sales WHERE lower(trim(country)) IN ('england','españa','espana','fr','u.s.a','u.s.a.','usa','u.s.','us','uk','u.k','u.k.','gb','eire','rsa')",
            "leading description asterisks": "SELECT count(*) FROM sales WHERE substr(trim(\" Description\"), 1, 1) = '*'",
            "CUST-prefixed IDs": 'SELECT count(*) FROM sales WHERE upper(trim("Customer ID")) LIKE \'CUST-%\'',
            "stock codes not exactly five numeric digits": "SELECT count(*) FROM sales WHERE stock_code IS NULL OR NOT regexp_matches(stock_code, '^[0-9]{5}$')",
            "reported suffixed stock codes": "SELECT count(*) FROM sales WHERE upper(stock_code) IN ('84596L','84510A','16161G','84711B','15056P')",
        }
        failures = {label: int(con.execute(sql).fetchone()[0]) for label, sql in assertions.items()}
        failures = {label: count for label, count in failures.items() if count}
        if failures:
            raise RuntimeError(f"Post-load cleaning assertions failed: {failures}")

        # Every post-load assertion, including the exact five-digit stock-code contract, must be zero.
        country_counts = con.execute('SELECT country, count(*) FROM sales GROUP BY 1 ORDER BY 2 DESC, 1').fetchall()
        con.close()
        con = None
    except Exception:
        if con is not None:
            con.close()
        temp_db.unlink(missing_ok=True)
        raise

    # Replace only after the temporary database is closed and validated. On
    # Windows, a GUI connection to the old DB can block replacement; in that
    # case the helper preserves the new DB instead of deleting it.
    installed_path = install_database_with_windows_lock_handling(temp_db)

    step("load_and_validate", len(df), row_count,
         "created sales; checked eight exact columns, types, row count, and forbidden-pattern assertions")
    log.info("Top countries: %s", ", ".join(f"{c} ({n})" for c, n in country_counts[:12]))
    log.info("Database written: %s", installed_path)
    return row_count


def md(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ").replace("\r", " ")


def write_report(profile: list[tuple[str, int, int, int, int]], source_name: str,
                 digest: str, raw_rows: int, final_rows: int) -> None:
    lines = [
        "# Retail sales cleaning report", "",
        "Generated by `pipeline.py`; all counts are measured from this execution.", "",
        "## Output schema", "",
        "`sales` has exactly eight original fields, in this order:", "", "```text",
        *OUTPUT_COLUMNS, "```", "",
        "`Unnamed: 8` is profiled and dropped. No helper/derived columns are stored in DuckDB.", "",
        "## Raw source profile", "",
        "| Column | Blank | Placeholder | Outer spaces | Distinct |", "|---|---:|---:|---:|---:|",
    ]
    lines.extend(f"| `{md(c)}` | {b} | {p} | {s} | {d} |" for c, b, p, s, d in profile)
    lines.extend([
        "", "## Problems, actions, and justifications", "",
        "Counts for exclusion rules can overlap when one row has multiple problems. Stage row counts count unique rows.", "",
        "| Column | Problem | Action | Count | Why | Example source rows |", "|---|---|---|---:|---|---|",
    ])
    for item in decisions:
        lines.append("| {column} | {problem} | {action} | {rows} | {why} | {examples} |".format(
            column=md(item["column"]), problem=md(item["problem"]), action=md(item["action"]),
            rows=item["rows"], why=md(item["why"]), examples=md(item["examples"] or "—")))
    lines.extend(["", "## Pipeline row counts", "", "| Stage | In | Out | Explanation |", "|---|---:|---:|---|"])
    lines.extend(f"| {name} | {a} | {b} | {md(reason)} |" for name, a, b, reason in steps)
    lines.extend([
        "", "## Explicit treatment of the values you reported", "",
        "| Reported value | Treatment | Justification |", "|---|---|---|",
        "| `C560608`, `C560649`, and all `C...` invoice IDs | Excluded from `sales` | C-prefixed invoices are cancellation/credit-note events, not completed positive sales. |",
        "| `A...` invoice IDs | Excluded from `sales` | Accounting adjustments are not ordinary product sales. |",
        "| `POST`, `M`, `DOT`, `C2`, `D`, `S`, fee/voucher/catalog codes | Excluded from `sales` | These are service, fee, manual, voucher, or catalog lines rather than ordinary merchandise. |",
        "| `MANUAL`, POSTAGE, CARRIAGE, DISCOUNT, damage/check notes | Excluded from `sales` | Operational/accounting descriptions are not product lines. |",
        "| Negative `QTY` | Excluded; never converted to absolute value | A negative quantity is a return/correction/sign issue. `abs()` would turn it into a false positive sale. |",
        f"| `QTY` >= {QTY_HARD_OUTLIER_THRESHOLD:,}, including `80,999` | Quantity set to NULL; transaction row retained | The supplied audit identifies quantities >= 10,000 as extreme. This absolute threshold applies even when there are too few rows for statistical outlier detection. |",
        "| `CUST-16271` and other `CUST-<digits>` | Prefix removed, e.g. `16271` | It is the same numeric customer key with a redundant text prefix. |",
        "| `England` | Converted to `United Kingdom` | This mapping was explicitly requested. |",
        "| `España` / `Espana` | Converted to `Spain` | Accented and unaccented spellings identify the same country. |",
        "| `Fr` | Converted to `France` | Explicit country abbreviation from the source. |",
        "| `U.S.A`, `U.S.A.`, `USA`, `U.S.`, `US` | Converted to `United States` | Common abbreviations are standardized to one country label. |",
        "| Description beginning with `*` | Remove leading asterisk marker(s) | Leading asterisks are formatting/bullet markers; internal asterisks are preserved. |",
        "| `84596L`, `84510A`, `16161G`, `84711B`, `15056P`, and all other non-five-digit stock codes | Excluded rows | This output keeps only stock codes matching exactly five numeric digits. Suffixes are not stripped because they may identify different products; no base-code mapping is invented. |",
        "| Exactly five-digit numeric stock codes | Retained | This is the explicit stock-code eligibility rule for the cleaned product-sales table. |",
        "",
        "## Numerical outlier treatment",
        "",
        f"QTY is first subject to a hard domain threshold: every quantity >= {QTY_HARD_OUTLIER_THRESHOLD:,} is set to NULL regardless of product group size. This directly implements the supplied audit's definition of extreme quantities and catches values such as 80,999. After removing those hard-limit values from the reference distribution, remaining positive quantities are assessed per stock code with an upper Tukey fence on log1p(QTY), using at least {OUTLIER_MIN_GROUP_SIZE} observations; if IQR is zero, the fallback is max(10×group median, group median+50).",
        f"Positive Unit Price (£) values are assessed separately per stock code using two-sided Tukey 1.5×IQR fences on log(price), with at least {OUTLIER_MIN_GROUP_SIZE} observations; if IQR is zero, values below median/{PRICE_ZERO_IQR_MULTIPLIER} or above median×{PRICE_ZERO_IQR_MULTIPLIER} are flagged. Outlier numeric cells are set to NULL and transaction rows are retained. No value is capped or imputed because that would invent a replacement amount. Small groups are reported as not statistically assessed; the QTY hard limit still applies to them.",
        "",
        "## Sales-only scope", "",
        "This table is intentionally a positive-merchandise-sales dataset. It excludes cancellation invoices, accounting-adjustment invoices, service/fee/voucher lines, operational-description lines, every row whose stock code is not exactly five numeric digits, negative quantities, zero quantities, and negative prices. For a complete financial ledger or net-sales calculation, retain the raw data and build a separate returns/adjustments table; do not calculate net sales from this sales-only table alone.", "",
        "Negative quantities and negative prices are never changed to positive values. Exact duplicate raw records are removed before standardization, keeping the first occurrence. Missing/ambiguous field values become NULL rather than being guessed.", "",
        "## Run summary", "",
        f"- Source: `{md(source_name)}`", f"- SHA-256: `{digest}`", f"- Raw rows: **{raw_rows:,}**",
        f"- Rows in `sales`: **{final_rows:,}**", f"- Rows removed overall: **{raw_rows-final_rows:,}**", "",
        "## Limitations", "",
        "- The sales table intentionally retains only exactly five-digit numeric stock codes. All suffixed alphanumeric codes are excluded as rows rather than stripped into potentially incorrect base codes.",
        f"- QTY values >= {QTY_HARD_OUTLIER_THRESHOLD:,} always become NULL. Less extreme QTY and price outliers use per-stock-code statistical rules and require at least {OUTLIER_MIN_GROUP_SIZE} usable observations; small groups are not statistically classified.",
        "- Other non-numeric customer identifiers not matching CUST- followed by digits remain text rather than being guessed or deleted.",
        "- Ambiguous comma-only prices with three trailing digits are set to NULL for review.",
        "- Unsupported date formats remain NULL; no date is copied from another invoice line.",
        "- Keep the raw source if returns, cancellations, refunds, or accounting adjustments are needed later.", "",
    ])
    REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
    log.info("Audit report written: %s", REPORT_PATH)


def main() -> None:
    reset_audit()
    raw, digest, source_name = ingest()
    profile = profile_raw(raw)
    raw_rows = len(raw)
    df = remove_obvious_junk(raw)
    df = remove_exact_duplicates(df)
    df = drop_extra_column(df)
    df = clean_values(df)
    df = filter_sales_rows(df)
    df = treat_numeric_outliers(df)
    final_rows = load_to_duckdb(df)
    write_report(profile, source_name, digest, raw_rows, final_rows)


if __name__ == "__main__":
    main()
