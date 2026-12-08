"""LangChain tools the HiveQL -> BigQuery conversion agent can call.

The tools give the LLM deterministic, project-specific facts instead of
relying on its memory:

* ``get_table_schema``           - column list of a table defined in the source HiveQL
* ``map_hive_type``              - Hive data type -> BigQuery data type
* ``lookup_function_mapping``    - Hive function -> BigQuery equivalent + semantic trap
* ``convert_date_format``        - Java/Hive date pattern -> BigQuery format string
* ``check_unsupported_features`` - Hive constructs that need rewriting or manual review
* ``validate_bigquery_sql``      - run the project validator on a candidate conversion

Bind them to a chat model with ``llm.bind_tools(ALL_TOOLS)`` or pass
``ALL_TOOLS`` to a LangGraph ``ToolNode``.
"""

from __future__ import annotations

import re
from pathlib import Path

from langchain_core.tools import tool

from utils.logger import get_logger
from utils.validator import (
    HIVE_FUNCTION_RULES,
    HIVE_SYNTAX_RULES,
    _scan_sql,
    validate_hive_to_bq,
)

logger = get_logger(__name__)

SRC_DIR = Path(__file__).resolve().parent.parent  # .../src
SOURCE_SQL_DIR = SRC_DIR / "original_code"
SOURCE_SQL_PATTERN = "*.hql"

# ---------------------------------------------------------------------------
# Reference data
# ---------------------------------------------------------------------------
SCALAR_TYPE_MAP: dict[str, str] = {
    "TINYINT": "INT64",
    "SMALLINT": "INT64",
    "INT": "INT64",
    "INTEGER": "INT64",
    "BIGINT": "INT64",
    "FLOAT": "FLOAT64",
    "DOUBLE": "FLOAT64",
    "DOUBLE PRECISION": "FLOAT64",
    "STRING": "STRING",
    "VARCHAR": "STRING",
    "CHAR": "STRING",
    "BOOLEAN": "BOOL",
    "BINARY": "BYTES",
    "DATE": "DATE",
    "TIMESTAMP": "DATETIME",
    "INTERVAL": "INTERVAL",
}

# hive function -> (bigquery equivalent, note)
FUNCTION_MAP: dict[str, tuple[str, str]] = {
    "nvl": ("IFNULL(a, b)", ""),
    "coalesce": ("COALESCE(...)", "Same semantics."),
    "collect_list": ("ARRAY_AGG(x IGNORE NULLS)", "Hive drops NULLs; BigQuery errors on NULL array elements without IGNORE NULLS."),
    "collect_set": ("ARRAY_AGG(DISTINCT x IGNORE NULLS)", "Element order is not guaranteed in either engine."),
    "size": ("ARRAY_LENGTH(a)", "Hive size(NULL) = -1, BigQuery returns NULL; wrap IFNULL(ARRAY_LENGTH(a), -1) if relied on."),
    "array_contains": ("v IN UNNEST(a)", ""),
    "explode": ("CROSS JOIN UNNEST(a) AS x", "LATERAL VIEW OUTER explode -> LEFT JOIN UNNEST(a) AS x ON TRUE."),
    "posexplode": ("UNNEST(a) AS x WITH OFFSET AS pos", ""),
    "sort_array": ("ARRAY(SELECT x FROM UNNEST(a) AS x ORDER BY x)", ""),
    "named_struct":("STRUCT(v1 AS f1, v2 AS f2)", ""),
    "map_keys": ("ARRAY(SELECT key FROM UNNEST(m))", "Assumes MAP was migrated to ARRAY<STRUCT<key, value>>."),
    "map_values": ("ARRAY(SELECT value FROM UNNEST(m))", "Assumes MAP was migrated to ARRAY<STRUCT<key, value>>."),
    "str_to_map": ("-- TODO(REVIEW)", "No BigQuery equivalent; use SPLIT + ARRAY<STRUCT> or JSON."),
    "rlike": ("REGEXP_CONTAINS(s, r'p')", ""),
    "regexp": ("REGEXP_CONTAINS(s, r'p')", ""),
    "regexp_extract": ("REGEXP_EXTRACT(s, r'p')", "BigQuery allows at most one capture group and has no index argument; Hive returns '' on no match, BigQuery NULL -> IFNULL(..., '')."),
    "regexp_replace": ("REGEXP_REPLACE(s, r'p', r'repl')", "Back-references $1 -> \\1."),
    "split": ("SPLIT(s, 'delim')", "BigQuery delimiter is literal; for a regex delimiter use REGEXP_EXTRACT_ALL."),
    "instr": ("STRPOS(s, t)", ""),
    "locate": ("STRPOS(s, t)", "Argument order flips: locate(substr, str) -> STRPOS(str, substr)."),
    "concat": ("CONCAT(a, b)", "Returns NULL if any argument is NULL, same as Hive."),
    "concat_ws": ("ARRAY_TO_STRING([a, b], sep)", "Hive skips NULLs; ARRAY_TO_STRING also skips NULLs. For arrays: ARRAY_TO_STRING(arr, sep)."),
    "substr": ("SUBSTR(s, pos, len)", ""),
    "substring": ("SUBSTR(s, pos, len)", ""),
    "length": ("LENGTH(s)", ""),
    "lower": ("LOWER(s)", ""),
    "lcase": ("LOWER(s)", ""),
    "upper": ("UPPER(s)", ""),
    "ucase": ("UPPER(s)", ""),
    "trim": ("TRIM(s)", ""),
    "lpad": ("LPAD(s, n, pad)", ""),
    "rpad": ("RPAD(s, n, pad)", ""),
    "get_json_object": ("JSON_EXTRACT_SCALAR(j, '$.path')", "Returns STRING; for objects/arrays use JSON_EXTRACT."),
    "json_tuple": ("JSON_EXTRACT_SCALAR(j, '$.k1'), JSON_EXTRACT_SCALAR(j, '$.k2')", "One call per key."),
    "to_date": ("DATE(ts)", "For STRING input use SAFE_CAST(s AS DATE)."),
    "datediff": ("DATE_DIFF(DATE(a), DATE(b), DAY)", ""),
    "date_add": ("DATE_ADD(d, INTERVAL n DAY)", ""),
    "date_sub": ("DATE_SUB(d, INTERVAL n DAY)", ""),
    "add_months": ("DATE_ADD(d, INTERVAL n MONTH)", "Hive snaps to last day of month when input is last day; BigQuery does not. Flag if relied on."),
    "months_between": ("DATE_DIFF(a, b, MONTH)", "Hive returns a fractional value; BigQuery an integer. Flag."),
    "last_day": ("LAST_DAY(d)", ""),
    "trunc": ("DATE_TRUNC(d, MONTH)", "Map Hive unit ('MM', 'YYYY') to MONTH / YEAR."),
    "date_format": ("FORMAT_DATE(fmt, d) / FORMAT_DATETIME(fmt, ts)", "Convert the pattern with convert_date_format."),
    "unix_timestamp": ("UNIX_SECONDS(CURRENT_TIMESTAMP()) / UNIX_SECONDS(PARSE_TIMESTAMP(fmt, s))", "Convert the pattern with convert_date_format."),
    "from_unixtime": ("FORMAT_TIMESTAMP(fmt, TIMESTAMP_SECONDS(x))", "Convert the pattern with convert_date_format; BigQuery uses UTC."),
    "from_utc_timestamp": ("DATETIME(ts, tz)", ""),
    "to_utc_timestamp": ("TIMESTAMP(dt, tz)", ""),
    "current_date": ("CURRENT_DATE()", ""),
    "current_timestamp": ("CURRENT_DATETIME()", "Use CURRENT_TIMESTAMP() if the target column is TIMESTAMP."),
    "year": ("EXTRACT(YEAR FROM d)", ""),
    "month": ("EXTRACT(MONTH FROM d)", ""),
    "day": ("EXTRACT(DAY FROM d)", ""),
    "dayofmonth": ("EXTRACT(DAY FROM d)", ""),
    "hour": ("EXTRACT(HOUR FROM ts)", ""),
    "minute": ("EXTRACT(MINUTE FROM ts)", ""),
    "second": ("EXTRACT(SECOND FROM ts)", ""),
    "weekofyear": ("EXTRACT(ISOWEEK FROM d)", ""),
    "percentile_approx": ("APPROX_QUANTILES(x, 100)[OFFSET(CAST(p * 100 AS INT64))]", ""),
    "percentile": ("PERCENTILE_CONT(x, p) OVER ()", "Analytic only in BigQuery; may need a subquery."),
    "pmod": ("MOD(MOD(a, b) + b, b)", "Hive pmod is always non-negative."),
    "rand": ("RAND()", "Seeded rand(seed) is not supported."),
    "if": ("IF(cond, a, b)", ""),
    "nullif": ("NULLIF(a, b)", ""),
    "md5": ("TO_HEX(MD5(s))", "BigQuery MD5 returns BYTES."),
    "sha2": ("TO_HEX(SHA256(s))", "BigQuery returns BYTES; pick SHA256/SHA512 by bit length."),
    "base64": ("TO_BASE64(b)", ""),
    "unbase64": ("FROM_BASE64(s)", ""),
    "row_number": ("ROW_NUMBER() OVER (...)", ""),
    "first_value": ("FIRST_VALUE(x IGNORE NULLS) OVER (...)", "Hive first_value(x, true) skips NULLs."),
    "last_value": ("LAST_VALUE(x IGNORE NULLS) OVER (...)", "Hive last_value(x, true) skips NULLs."),
}

# Java SimpleDateFormat tokens (longest first) -> BigQuery format elements
DATE_FORMAT_TOKENS: tuple[tuple[str, str], ...] = (
    ("yyyy", "%Y"),
    ("yy", "%y"),
    ("MMMM", "%B"),
    ("MMM", "%b"),
    ("MM", "%m"),
    ("dd", "%d"),
    ("EEEE", "%A"),
    ("EEE", "%a"),
    ("HH", "%H"),
    ("hh", "%I"),
    ("mm", "%M"),
    ("ss.SSSSSS", "%E6S"),
    ("ss.SSS", "%E3S"),
    ("ss", "%S"),
    ("a", "%p"),
    ("XXX", "%Ez"),
    ("Z", "%z"),
    ("z", "%Z"),
    ("D", "%j"),
)

# Constructs with no direct BigQuery equivalent; checked on raw (unmasked) SQL.
EXTRA_FEATURE_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\$\{(?:hiveconf|hivevar|env|system)?:?[A-Za-z_][\w.]*\}"), "Hive variable substitution ${...}: use DECLARE/SET script variables or @query parameters"),
    (re.compile(r"\bCREATE\s+EXTERNAL\s+TABLE\b", re.I), "EXTERNAL TABLE: needs a BigQuery external table (CREATE EXTERNAL TABLE ... OPTIONS(uris=...)) or a load job; flag for review"),
    (re.compile(r"\bLOCATION\s+'", re.I), "LOCATION clause: storage paths do not exist in BigQuery; drop or move to external-table OPTIONS"),
    (re.compile(r"\bINSERT\s+OVERWRITE\s+(?:LOCAL\s+)?DIRECTORY\b", re.I), "INSERT OVERWRITE DIRECTORY: use EXPORT DATA OPTIONS(uri='gs://...', format=...) AS SELECT ..."),
    (re.compile(r"\bALTER\s+TABLE\b[^;]*\bADD\s+(?:IF\s+NOT\s+EXISTS\s+)?PARTITION\b", re.I), "ALTER TABLE ... ADD PARTITION: BigQuery creates partitions automatically; remove"),
    (re.compile(r"\bALTER\s+TABLE\b[^;]*\bDROP\s+(?:IF\s+EXISTS\s+)?PARTITION\b", re.I), "ALTER TABLE ... DROP PARTITION: use DELETE FROM ... WHERE <partition_col> = ..."),
    (re.compile(r"\bjson_tuple\s*\(", re.I), "json_tuple(): no BigQuery equivalent; use one JSON_EXTRACT_SCALAR(j, '$.key') per key"),
    (re.compile(r"\bsort_array\s*\(", re.I), "sort_array(): use ARRAY(SELECT x FROM UNNEST(a) AS x ORDER BY x)"),
    (re.compile(r"\bTRANSFORM\s*\(", re.I), "TRANSFORM (custom script): no BigQuery equivalent; rewrite in SQL or a UDF and flag TODO(REVIEW)"),
    (re.compile(r"\bCREATE\s+(?:TEMPORARY\s+)?FUNCTION\b", re.I), "Custom Hive UDF: re-implement as a BigQuery SQL/JavaScript UDF and flag TODO(REVIEW)"),
    (re.compile(r"\bTABLESAMPLE\s*\(\s*BUCKET\b", re.I), "TABLESAMPLE(BUCKET ...): BigQuery supports only TABLESAMPLE SYSTEM (n PERCENT)"),
    (re.compile(r"\bCLUSTER\s+BY\b", re.I), "Query-level CLUSTER BY: remove, or ORDER BY if result order matters"),
    (re.compile(r"\bUNIONTYPE\s*<", re.I), "UNIONTYPE: no BigQuery equivalent; flag TODO(REVIEW)"),
    (re.compile(r"\bLOAD\s+DATA\b", re.I), "LOAD DATA: use the BigQuery LOAD DATA statement or a load job with GCS URIs"),
)

_CREATE_TABLE_RE = re.compile(
    r"\bCREATE\s+(?:EXTERNAL\s+|TEMPORARY\s+)*TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([`\w.]+)\s*",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _split_top_level(text: str, sep: str = ",") -> list[str]:
    """Split on ``sep`` ignoring separators nested in (), <> or []."""
    parts, depth, current = [], 0, []
    for ch in text:
        if ch in "(<[":
            depth += 1
        elif ch in ")>]":
            depth -= 1
        if ch == sep and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    if "".join(current).strip():
        parts.append("".join(current).strip())
    return parts


def _balanced_block(text: str, open_idx: int) -> str | None:
    """Return the contents of the parenthesised block starting at ``open_idx``."""
    depth = 0
    for i in range(open_idx, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return text[open_idx + 1 : i]
    return None


def _hive_type_to_bq(hive_type: str) -> str:
    """Recursively map a Hive type expression to BigQuery."""
    t = hive_type.strip()
    upper = t.upper()

    if upper.startswith("ARRAY<") and t.endswith(">"):
        return f"ARRAY<{_hive_type_to_bq(t[6:-1])}>"
    if upper.startswith("STRUCT<") and t.endswith(">"):
        fields = []
        for f in _split_top_level(t[7:-1]):
            name, _, ftype = f.partition(":")
            fields.append(f"{name.strip()} {_hive_type_to_bq(ftype)}")
        return f"STRUCT<{', '.join(fields)}>"
    if upper.startswith("MAP<") and t.endswith(">"):
        key, value = (_split_top_level(t[4:-1]) + ["STRING"])[:2]
        return f"ARRAY<STRUCT<key {_hive_type_to_bq(key)}, value {_hive_type_to_bq(value)}>>"

    m = re.fullmatch(r"(?:DECIMAL|NUMERIC)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+))?\s*\))?", upper)
    if m:
        precision = int(m.group(1) or 10)
        scale = int(m.group(2) or 0)
        if precision - scale <= 29 and scale <= 9:
            return f"NUMERIC({precision}, {scale})" if m.group(1) else "NUMERIC"
        return f"BIGNUMERIC({precision}, {scale})"

    base = re.sub(r"\s*\(.*\)$", "", upper)  # VARCHAR(20) -> VARCHAR
    return SCALAR_TYPE_MAP.get(base, f"UNKNOWN({t})")


def _parse_columns(block: str) -> list[tuple[str, str]]:
    columns = []
    for col in _split_top_level(block):
        col = re.sub(r"\s+COMMENT\s+''.*$", "", col, flags=re.I | re.S).strip()
        m = re.match(r"([`\w]+)\s+(.+)", col, re.S)
        if m:
            columns.append((m.group(1).strip("`"), " ".join(m.group(2).split())))
    return columns


def _find_table_ddls() -> dict[str, dict]:
    """Index every CREATE TABLE in the source HiveQL files by table name."""
    tables: dict[str, dict] = {}
    for path in sorted(SOURCE_SQL_DIR.glob(SOURCE_SQL_PATTERN)):
        comment_free, _, _ = _scan_sql(path.read_text(encoding="utf-8"))
        for match in _CREATE_TABLE_RE.finditer(comment_free):
            name = match.group(1).strip("`")
            rest = comment_free[match.end():]
            entry = {"file": path.name, "columns": [], "partitions": [], "ctas": False}
            if rest.startswith("("):
                entry["columns"] = _parse_columns(_balanced_block(rest, 0) or "")
            stmt = rest.split(";", 1)[0]
            pm = re.search(r"\bPARTITIONED\s+BY\s*\(", stmt, re.I)
            if pm:
                entry["partitions"] = _parse_columns(_balanced_block(stmt, pm.end() - 1) or "")
            entry["ctas"] = bool(re.search(r"\bAS\s+SELECT\b|\bAS\s*$|\bAS\s+WITH\b", stmt, re.I)) and not entry["columns"]
            tables[name.lower()] = {"name": name, **entry}
    return tables


def _line_of(sql: str, pos: int) -> int:
    return sql.count("\n", 0, pos) + 1


# ---------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------
@tool
def get_table_schema(table_name: str) -> str:
    """Get the column names and types of a table defined in the source HiveQL files.

    Use this before converting DDL or when you need a column's type to choose a
    correct CAST, partition column or UNNEST. Accepts 'db.table' or just 'table'.
    Returns Hive types alongside the mapped BigQuery types.
    """
    tables = _find_table_ddls()
    key = table_name.strip().strip("`").lower()
    entry = tables.get(key) or next(
        (t for k, t in tables.items() if k.split(".")[-1] == key.split(".")[-1]), None
    )
    if entry is None:
        known = ", ".join(sorted(t["name"] for t in tables.values())) or "none"
        return (
            f"Table '{table_name}' is not defined in any source file. "
            f"Do not invent its columns; use a {{{{PROJECT_ID}}}} placeholder and keep columns as referenced. "
            f"Known tables: {known}"
        )

    lines = [f"Table {entry['name']} (defined in {entry['file']})"]
    if entry["ctas"]:
        lines.append("Created with CREATE TABLE ... AS SELECT; columns come from the SELECT list.")
    for label, cols in (("Columns", entry["columns"]), ("Partition columns", entry["partitions"])):
        if cols:
            lines.append(f"{label}:")
            lines += [f"  {name}: {htype} -> {_hive_type_to_bq(htype)}" for name, htype in cols]
    for name, htype in entry["partitions"]:
        if _hive_type_to_bq(htype) not in ("DATE", "DATETIME", "INT64"):
            lines.append(
                f"NOTE: partition column '{name}' is {htype}; BigQuery partitions only on "
                "DATE/TIMESTAMP/DATETIME/INT64, so cast it (e.g. DATE) or flag TODO(REVIEW)."
            )
    logger.debug("get_table_schema(%s) -> %d column(s)", table_name, len(entry["columns"]))
    return "\n".join(lines)


@tool
def map_hive_type(hive_type: str) -> str:
    """Map a Hive data type to its BigQuery equivalent.

    Handles nested types, e.g. 'ARRAY<STRUCT<a:INT,b:MAP<STRING,DOUBLE>>>',
    and DECIMAL precision (NUMERIC vs BIGNUMERIC).
    """
    bq_type = _hive_type_to_bq(hive_type)
    notes = []
    if "MAP<" in hive_type.upper():
        notes.append("MAP has no BigQuery equivalent; mapped to ARRAY<STRUCT<key, value>> (or use JSON). Add a TODO(REVIEW).")
    if re.search(r"\bTIMESTAMP\b", hive_type, re.I):
        notes.append("Hive TIMESTAMP has no timezone -> DATETIME. Use TIMESTAMP only if values are UTC.")
    if bq_type.startswith("UNKNOWN"):
        notes.append("Unrecognised type; flag TODO(REVIEW).")
    return bq_type + ("".join(f"\nNOTE: {n}" for n in notes))


@tool
def lookup_function_mapping(hive_function: str) -> str:
    """Look up the BigQuery equivalent of a Hive function and its semantic traps.

    Pass just the function name, e.g. 'collect_set' or 'regexp_extract'.
    """
    name = hive_function.strip().lower().rstrip("()")
    if name not in FUNCTION_MAP:
        return (
            f"No mapping recorded for '{hive_function}'. If BigQuery has a function with the "
            "same name and semantics, keep it; otherwise add -- TODO(REVIEW)."
        )
    bq, note = FUNCTION_MAP[name]
    return f"{name} -> {bq}" + (f"\nNOTE: {note}" if note else "")


@tool
def convert_date_format(hive_format: str) -> str:
    """Convert a Hive/Java date pattern (e.g. 'yyyy-MM-dd HH:mm:ss') to a BigQuery
    format string (e.g. '%Y-%m-%d %H:%M:%S') for FORMAT_*/PARSE_* functions."""
    out, i = [], 0
    while i < len(hive_format):
        if hive_format[i] == "'":  # quoted literal
            end = hive_format.find("'", i + 1)
            end = len(hive_format) if end == -1 else end
            out.append(hive_format[i + 1 : end] or "'")
            i = end + 1
            continue
        for token, bq in DATE_FORMAT_TOKENS:
            if hive_format.startswith(token, i):
                out.append(bq)
                i += len(token)
                break
        else:
            out.append("%%" if hive_format[i] == "%" else hive_format[i])
            i += 1
    return "".join(out)


@tool
def check_unsupported_features(sql_query: str) -> list[str]:
    """Check HiveQL for features that BigQuery does not support directly.

    Returns one entry per finding as 'line N: <feature>: <how to handle it>'.
    Run this on the source HiveQL before converting so nothing is missed.
    """
    _, masked, _ = _scan_sql(sql_query)
    findings: list[str] = []

    for pattern, message in (*HIVE_SYNTAX_RULES, *HIVE_FUNCTION_RULES):
        for match in pattern.finditer(masked):
            findings.append(f"line {_line_of(masked, match.start())}: {message}")

    # Variables live inside string literals, so check the raw SQL for those rules.
    for pattern, message in EXTRA_FEATURE_RULES:
        target = sql_query if pattern.pattern.startswith(r"\$") else masked
        for match in pattern.finditer(target):
            findings.append(f"line {_line_of(target, match.start())}: {message}")

    # Multi-insert: one statement (FROM src INSERT ... INSERT ...) feeding several targets.
    offset = 0
    for stmt in masked.split(";"):
        inserts = list(re.finditer(r"\bINSERT\s+(?:OVERWRITE|INTO)\b", stmt, re.I))
        if len(inserts) > 1:
            findings.append(
                f"line {_line_of(masked, offset + inserts[0].start())}: Multi-insert "
                f"({len(inserts)} INSERTs from one FROM): split into one statement per target, "
                "materialising the shared source in a TEMP TABLE"
            )
        offset += len(stmt) + 1

    findings = sorted(dict.fromkeys(findings), key=lambda f: int(f.split(":")[0][5:]))
    logger.debug("check_unsupported_features found %d item(s)", len(findings))
    return findings


@tool
def validate_bigquery_sql(original_sql: str, converted_sql: str) -> str:
    """Validate a candidate BigQuery conversion against its HiveQL source.

    Checks leftover Hive syntax/functions, BigQuery dialect rules, function
    arity, DDL types, transaction pairing and dropped statements. Call it on
    your draft and fix every error before giving the final answer.
    """
    result = validate_hive_to_bq(original_sql, converted_sql)
    lines = ["VALID" if result.is_valid else f"INVALID ({len(result.errors)} error(s))"]
    lines += [f"ERROR: {e}" for e in result.errors]
    lines += [f"WARNING: {w}" for w in result.warnings]
    return "\n".join(lines)


ALL_TOOLS = [
    get_table_schema,
    map_hive_type,
    lookup_function_mapping,
    convert_date_format,
    check_unsupported_features,
    validate_bigquery_sql,
]
