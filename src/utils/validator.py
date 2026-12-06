"""Validation checks for HiveQL -> Google BigQuery Standard SQL conversion.

Combines lexical/structural checks, leftover HiveQL syntax & function leakage
detection, BigQuery dialect rule verification, semantic arity checks, and
optional ``sqlglot`` BigQuery AST parsing (when ``sqlglot`` is installed).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Iterator

from utils.logger import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Rules (applied to comment-, string-, and backtick-masked SQL)
# ---------------------------------------------------------------------------
HIVE_SYNTAX_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\bSET\s+(?:hive|mapred|mapreduce|tez)\b", re.IGNORECASE),
        "Hive session setting (SET ...) must be removed for BigQuery",
    ),
    (
        re.compile(r"\bADD\s+(?:JAR|FILE)\b", re.IGNORECASE),
        "Hive ADD JAR/FILE command is unsupported in BigQuery",
    ),
    (
        re.compile(r"\bMSCK\s+REPAIR\b", re.IGNORECASE),
        "Hive MSCK REPAIR is unsupported in BigQuery",
    ),
    (
        re.compile(
            r"\bSTORED\s+AS\s+(?:ORC|PARQUET|AVRO|TEXTFILE|SEQUENCEFILE|RCFILE|JSONFILE|INPUTFORMAT)\b",
            re.IGNORECASE,
        ),
        "Hive STORED AS clause is unsupported in BigQuery DDL",
    ),
    (
        re.compile(r"\bROW\s+FORMAT\s+(?:DELIMITED|SERDE)\b", re.IGNORECASE),
        "Hive ROW FORMAT clause is unsupported in BigQuery DDL",
    ),
    (
        re.compile(r"\bFIELDS\s+TERMINATED\s+BY\b", re.IGNORECASE),
        "Hive FIELDS TERMINATED BY is unsupported in BigQuery DDL",
    ),
    (
        re.compile(r"\bTBLPROPERTIES\s*\(", re.IGNORECASE),
        "Hive TBLPROPERTIES is unsupported in BigQuery DDL (use OPTIONS(...))",
    ),
    (
        re.compile(r"\bPARTITIONED\s+BY\s*\(", re.IGNORECASE),
        "Hive PARTITIONED BY is invalid in BigQuery (use PARTITION BY)",
    ),
    (
        re.compile(r"\bCLUSTERED\s+BY\b", re.IGNORECASE),
        "Hive CLUSTERED BY is invalid in BigQuery (use CLUSTER BY)",
    ),
    (
        re.compile(r"\bINSERT\s+OVERWRITE\b", re.IGNORECASE),
        "Hive INSERT OVERWRITE is unsupported in BigQuery (use CREATE OR REPLACE TABLE, MERGE, or transactional DELETE/INSERT)",
    ),
    (
        re.compile(r"\bLATERAL\s+VIEW\b", re.IGNORECASE),
        "Hive LATERAL VIEW must be converted to BigQuery UNNEST",
    ),
    (
        re.compile(r"\bDISTRIBUTE\s+BY\b", re.IGNORECASE),
        "Hive DISTRIBUTE BY is unsupported in BigQuery",
    ),
    (
        re.compile(r"\bSORT\s+BY\b", re.IGNORECASE),
        "Hive SORT BY is unsupported in BigQuery (use ORDER BY if ordering matters)",
    ),
    (
        re.compile(r"\bLEFT\s+SEMI\s+JOIN\b", re.IGNORECASE),
        "Hive LEFT SEMI JOIN is unsupported in BigQuery (use WHERE EXISTS)",
    ),
    (
        re.compile(r"\bMAP\s*<", re.IGNORECASE),
        "Hive MAP<K,V> data type is unsupported in BigQuery",
    ),
)

HIVE_FUNCTION_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\bnvl\s*\(", re.IGNORECASE),
        "Hive nvl() must be converted to IFNULL() or COALESCE()",
    ),
    (
        re.compile(r"\bcollect_list\s*\(", re.IGNORECASE),
        "Hive collect_list() must be converted to ARRAY_AGG(... IGNORE NULLS)",
    ),
    (
        re.compile(r"\bcollect_set\s*\(", re.IGNORECASE),
        "Hive collect_set() must be converted to ARRAY_AGG(DISTINCT ... IGNORE NULLS)",
    ),
    (
        re.compile(r"\bget_json_object\s*\(", re.IGNORECASE),
        "Hive get_json_object() must be converted to JSON_EXTRACT_SCALAR() or JSON_VALUE()",
    ),
    (
        re.compile(r"\bfrom_unixtime\s*\(", re.IGNORECASE),
        "Hive from_unixtime() must be converted to FORMAT_TIMESTAMP(..., TIMESTAMP_SECONDS(...))",
    ),
    (
        re.compile(r"\bunix_timestamp\s*\(", re.IGNORECASE),
        "Hive unix_timestamp() must be converted to UNIX_SECONDS(...)",
    ),
    (
        re.compile(r"\badd_months\s*\(", re.IGNORECASE),
        "Hive add_months() must be converted to DATE_ADD(..., INTERVAL n MONTH)",
    ),
    (
        re.compile(r"\bdate_format\s*\(", re.IGNORECASE),
        "Hive date_format() must be converted to FORMAT_DATE() or FORMAT_TIMESTAMP()",
    ),
    (
        re.compile(r"\bdatediff\s*\(", re.IGNORECASE),
        "Hive datediff() must be converted to BigQuery DATE_DIFF(..., DAY)",
    ),
    (
        re.compile(r"\brlike\b", re.IGNORECASE),
        "Hive RLIKE operator is unsupported in BigQuery (use REGEXP_CONTAINS)",
    ),
    (
        re.compile(r"\bconcat_ws\s*\(", re.IGNORECASE),
        "Hive concat_ws() is unsupported in BigQuery (use ARRAY_TO_STRING or STRING_AGG)",
    ),
    (
        re.compile(r"\barray_contains\s*\(", re.IGNORECASE),
        "Hive array_contains() must be converted to <value> IN UNNEST(<array>)",
    ),
    (
        re.compile(r"\bposexplode\s*\(", re.IGNORECASE),
        "Hive posexplode() must be converted to UNNEST(...) WITH OFFSET",
    ),
    (
        re.compile(r"\bexplode\s*\(", re.IGNORECASE),
        "Hive explode() must be converted to UNNEST(...)",
    ),
    (
        re.compile(r"\bpercentile_approx\s*\(", re.IGNORECASE),
        "Hive percentile_approx() must be converted to APPROX_QUANTILES()",
    ),
    (
        re.compile(r"\binstr\s*\(", re.IGNORECASE),
        "Hive instr() must be converted to STRPOS()",
    ),
    (
        re.compile(r"\bsize\s*\(", re.IGNORECASE),
        "Hive size() must be converted to ARRAY_LENGTH()",
    ),
    (
        re.compile(r"\bnamed_struct\s*\(", re.IGNORECASE),
        "Hive named_struct() must be converted to STRUCT()",
    ),
    (
        re.compile(r"\bstr_to_map\s*\(", re.IGNORECASE),
        "Hive str_to_map() is unsupported in BigQuery",
    ),
    (
        re.compile(r"\bto_date\s*\(", re.IGNORECASE),
        "Hive to_date() is unsupported in BigQuery (use DATE() or SAFE_CAST(... AS DATE))",
    ),
)

BIGQUERY_SYNTAX_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\bUNION\b(?!\s+(?:ALL|DISTINCT)\b)", re.IGNORECASE),
        "BigQuery requires UNION ALL or UNION DISTINCT (bare UNION is invalid)",
    ),
    (
        re.compile(r"\bAS\s+(?:DOUBLE|BINARY|VARCHAR|CHAR)\b", re.IGNORECASE),
        "Hive type (DOUBLE/BINARY/VARCHAR/CHAR) used in CAST; use BigQuery FLOAT64/BYTES/STRING",
    ),
)

LAZY_STUB_PATTERN = re.compile(
    r"--\s*(?:\.\.\.|rest\s+unchanged|remaining\s+statements?\s+omitted|todo:\s*implement\s+remaining)",
    re.IGNORECASE,
)

HIVE_IGNORED_STMT_PREFIX = re.compile(
    r"^\s*(?:SET\s+(?:hive|mapred|mapreduce|tez)\b|ADD\s+(?:JAR|FILE)\b|MSCK\s+REPAIR\b)",
    re.IGNORECASE,
)

PARTITION_BY_COL_PATTERN = re.compile(
    r"\bPARTITION\s+BY\s+([A-Za-z_][A-Za-z0-9_]*|`[^`]+`)\b(?!\s*\()",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of validating converted BigQuery SQL against Hive source SQL."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def summary(self) -> str | None:
        """Return a single combined error string, or None when valid."""
        if self.is_valid:
            return None
        return "; ".join(self.errors)


def _scan_sql(sql: str) -> tuple[str, str, list[str]]:
    """Single-pass lexical scanner for comments, quotes, backticks, and brackets.

    Returns:
        (comment_stripped_sql, fully_masked_sql, structural_errors)
        where ``fully_masked_sql`` replaces comments, string literals, and
        backticked identifiers with spaces/neutral placeholders so keyword and
        function regex checks never false-positive on comments or identifiers.
    """
    comment_free: list[str] = []
    masked: list[str] = []
    errors: list[str] = []
    stack: list[str] = []

    n = len(sql)
    i = 0
    while i < n:
        ch = sql[i]

        # Line comment: -- ...
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            end = sql.find("\n", i)
            if end == -1:
                i = n
            else:
                comment_free.append("\n")
                masked.append("\n")
                i = end + 1
            continue

        # Block comment: /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            if end == -1:
                errors.append("Unclosed block comment /* ... */")
                break
            newlines = sql[i : end + 2].count("\n")
            comment_free.append("\n" * newlines if newlines else " ")
            masked.append("\n" * newlines if newlines else " ")
            i = end + 2
            continue

        # Backticked identifier: `...`
        if ch == "`":
            end = sql.find("`", i + 1)
            if end == -1:
                errors.append("Unclosed backtick identifier (`)")
                break
            token = sql[i : end + 1]
            comment_free.append(token)
            masked.append("`id`")
            i = end + 1
            continue

        # Triple-quoted string: '''...''' or """..."""
        if ch in ("'", '"') and sql[i : i + 3] in ("'''", '"""'):
            delim = sql[i : i + 3]
            j = i + 3
            closed = False
            while j < n:
                if sql[j] == "\\":
                    j += 2
                    continue
                if sql[j : j + 3] == delim:
                    j += 3
                    closed = True
                    break
                j += 1
            if not closed:
                errors.append(f"Unclosed triple-quoted string ({delim})")
                break
            comment_free.append("''")
            masked.append("''")
            i = j
            continue

        # Single- or double-quoted string literal
        if ch in ("'", '"'):
            j = i + 1
            closed = False
            while j < n:
                if sql[j] == "\\":
                    j += 2
                    continue
                if sql[j] == ch:
                    j += 1
                    closed = True
                    break
                j += 1
            if not closed:
                errors.append(f"Unclosed string literal ({ch})")
                break
            comment_free.append("''")
            masked.append("''")
            i = j
            continue

        # Parentheses & brackets balance
        if ch in "([":
            stack.append(ch)
        elif ch == ")":
            if not stack or stack[-1] != "(":
                errors.append("Unmatched closing parenthesis ')'")
            else:
                stack.pop()
        elif ch == "]":
            if not stack or stack[-1] != "[":
                errors.append("Unmatched closing bracket ']'")
            else:
                stack.pop()

        comment_free.append(ch)
        masked.append(ch)
        i += 1

    for unclosed in stack:
        label = "parenthesis '('" if unclosed == "(" else "bracket '['"
        errors.append(f"Unclosed {label}")

    return "".join(comment_free), "".join(masked), errors


def _split_statements(sql: str) -> list[str]:
    """Split masked SQL on top-level semicolons into non-empty statements."""
    return [stmt.strip() for stmt in sql.split(";") if stmt.strip()]


def _iter_call_args(masked_sql: str, func_name: str) -> Iterator[list[str]]:
    """Yield top-level argument strings for every call to ``func_name(...)``."""
    pattern = re.compile(rf"\b{re.escape(func_name)}\s*\(", re.IGNORECASE)
    for match in pattern.finditer(masked_sql):
        start = match.end()
        depth = 1
        arg_start = start
        args: list[str] = []
        i = start
        while i < len(masked_sql) and depth > 0:
            ch = masked_sql[i]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    args.append(masked_sql[arg_start:i].strip())
                    break
            elif ch == "," and depth == 1:
                args.append(masked_sql[arg_start:i].strip())
                arg_start = i + 1
            i += 1
        if depth == 0:
            yield args


def _check_function_arities(masked_sql: str) -> list[str]:
    """Check BigQuery-specific argument signatures for converted functions."""
    errors: list[str] = []

    for func in ("DATE_ADD", "DATE_SUB"):
        for args in _iter_call_args(masked_sql, func):
            if len(args) != 2 or not re.search(r"\bINTERVAL\b", args[1], re.IGNORECASE):
                errors.append(
                    f"BigQuery {func}() requires (expr, INTERVAL <n> <PART>); "
                    f"found {len(args)} arg(s)"
                )

    for args in _iter_call_args(masked_sql, "REGEXP_EXTRACT"):
        if len(args) > 2:
            errors.append(
                "BigQuery REGEXP_EXTRACT() accepts at most 2 arguments "
                "(remove Hive capture-group index)"
            )

    return errors


def _check_ddl_types_and_partitioning(comment_free_sql: str) -> list[str]:
    """Check BigQuery DDL rules inside CREATE TABLE statements."""
    errors: list[str] = []
    for stmt in _split_statements(comment_free_sql):
        if not re.match(
            r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?TABLE\b",
            stmt,
            re.IGNORECASE,
        ):
            continue

        # Check invalid Hive column types inside DDL body
        if re.search(r"\bDOUBLE\b", stmt, re.IGNORECASE):
            errors.append("BigQuery DDL uses FLOAT64 instead of Hive DOUBLE")
        if re.search(r"\b(?:VARCHAR|CHAR)\s*\(", stmt, re.IGNORECASE):
            errors.append("BigQuery DDL uses STRING instead of VARCHAR/CHAR")
        if re.search(r"\bBINARY\b", stmt, re.IGNORECASE):
            errors.append("BigQuery DDL uses BYTES instead of BINARY")

        # Check PARTITION BY <col> where <col> is declared STRING in the same table
        part_match = PARTITION_BY_COL_PATTERN.search(stmt)
        if part_match:
            col_name = part_match.group(1).strip("`")
            if re.search(
                rf"\b{re.escape(col_name)}\b\s+STRING\b",
                stmt,
                re.IGNORECASE,
            ):
                errors.append(
                    f"BigQuery does not support PARTITION BY on STRING column '{col_name}'"
                )

    return errors


def _check_transactions_and_completeness(
    original_sql: str, masked_converted: str
) -> tuple[list[str], list[str]]:
    """Verify transaction pairing and statement coverage vs source HiveQL."""
    errors: list[str] = []
    warnings: list[str] = []

    begins = len(re.findall(r"\bBEGIN\s+TRANSACTION\b", masked_converted, re.IGNORECASE))
    ends = len(
        re.findall(
            r"\b(?:COMMIT|ROLLBACK)(?:\s+TRANSACTION)?\b",
            masked_converted,
            re.IGNORECASE,
        )
    )
    if begins != ends:
        errors.append(
            f"Unbalanced transactions: {begins} BEGIN TRANSACTION vs {ends} COMMIT/ROLLBACK"
        )

    _, orig_masked, _ = _scan_sql(original_sql)
    orig_stmts = [
        s for s in _split_statements(orig_masked) if not HIVE_IGNORED_STMT_PREFIX.match(s)
    ]
    conv_stmts = _split_statements(masked_converted)

    if orig_stmts and not conv_stmts:
        errors.append("Converted SQL has no executable statements")
    elif (
        re.search(r"\bCREATE\s+(?:EXTERNAL\s+)?TABLE\b", orig_masked, re.IGNORECASE)
        and not re.search(
            r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?TABLE\b",
            masked_converted,
            re.IGNORECASE,
        )
    ):
        errors.append("Source HiveQL defines CREATE TABLE, but converted BigQuery SQL omits it")

    if len(orig_stmts) > 1 and len(conv_stmts) < len(orig_stmts):
        warnings.append(
            f"Source has {len(orig_stmts)} non-SET statements while converted SQL has {len(conv_stmts)}; verify no statements were dropped"
        )

    return errors, warnings


def _check_sqlglot_bigquery(comment_free_sql: str) -> list[str]:
    """Run BigQuery AST parsing via sqlglot if installed (optional dependency)."""
    try:
        import sqlglot
        from sqlglot import errors as sqlglot_errors
    except ImportError:
        logger.debug("sqlglot not installed; skipping BigQuery AST parse check")
        return []

    # Replace {{placeholder}} tokens inside backticks so template placeholders don't fail AST parse
    sanitized = re.sub(r"\{\{([A-Za-z0-9_]+)\}\}", r"\1", comment_free_sql)
    try:
        sqlglot.parse(sanitized, read="bigquery")
    except sqlglot_errors.ParseError as exc:
        return [f"BigQuery SQL syntax error (sqlglot): {exc}"]
    return []


def validate_hive_to_bq(original_sql: str, converted_sql: str) -> ValidationResult:
    """Validate that converted SQL is structurally sound BigQuery SQL without Hive leakage."""
    if not converted_sql or not converted_sql.strip():
        return ValidationResult(is_valid=False, errors=["Converted SQL is empty"])

    errors: list[str] = []
    warnings: list[str] = []

    if LAZY_STUB_PATTERN.search(converted_sql):
        errors.append("Converted SQL appears truncated or contains placeholder stub comments")

    comment_free, masked, lexical_errors = _scan_sql(converted_sql)
    errors.extend(lexical_errors)

    if not comment_free.strip():
        errors.append("Converted SQL contains only comments and no executable SQL")
        return ValidationResult(is_valid=False, errors=errors, warnings=warnings)

    for pattern, message in (
        *HIVE_SYNTAX_RULES,
        *HIVE_FUNCTION_RULES,
        *BIGQUERY_SYNTAX_RULES,
    ):
        if pattern.search(masked):
            errors.append(message)

    errors.extend(_check_function_arities(masked))
    errors.extend(_check_ddl_types_and_partitioning(comment_free))

    tx_errors, tx_warnings = _check_transactions_and_completeness(original_sql, masked)
    errors.extend(tx_errors)
    warnings.extend(tx_warnings)

    # Collect TODO(REVIEW) markers as non-blocking warnings for visibility
    todo_count = len(re.findall(r"--\s*TODO\(REVIEW\):", converted_sql, re.IGNORECASE))
    if todo_count:
        warnings.append(f"{todo_count} TODO(REVIEW) item(s) flagged for manual review")

    if not lexical_errors:
        errors.extend(_check_sqlglot_bigquery(converted_sql))

    # Deduplicate while preserving order
    unique_errors = list(dict.fromkeys(errors))
    unique_warnings = list(dict.fromkeys(warnings))
    return ValidationResult(
        is_valid=len(unique_errors) == 0,
        errors=unique_errors,
        warnings=unique_warnings,
    )
