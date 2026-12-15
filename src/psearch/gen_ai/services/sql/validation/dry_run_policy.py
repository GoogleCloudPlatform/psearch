#
# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fail-closed SQL dry-run policy enforcing project and dataset allowlisting.

Parses BigQuery Standard SQL queries before they are submitted to BigQuery
``dry_run=True`` so callers cannot probe arbitrary projects, non-allowlisted
datasets, ``INFORMATION_SCHEMA`` / system metadata tables, or scripting/DDL
constructs.
"""

from dataclasses import dataclass
import os
import re
from typing import FrozenSet, Iterable, List, Optional, Tuple

MAX_DRY_RUN_SQL_CHARS = 200_000
DEFAULT_ALLOWED_DATASETS: FrozenSet[str] = frozenset({"psearch_raw", "psearch"})

_DATASET_NAME_RE = re.compile(r"\A[A-Za-z0-9_]{1,1024}\Z")
_TABLE_NAME_RE = re.compile(
    r"\A[A-Za-z0-9_]+(?:[*]|[$][A-Za-z0-9_]+|[@][0-9]+)?\Z"
)
_BIDI_AND_NUL_RE = re.compile(r"[\x00\u202a-\u202e\u2066-\u2069]")

_BLOCKED_METADATA_SEGMENTS: FrozenSet[str] = frozenset(
    {
        "information_schema",
        "__tables__",
        "__tables_summary__",
        "__partitions_summary__",
    }
)

_BUILTIN_ROUTINE_NAMESPACES: FrozenSet[str] = frozenset(
    {
        "safe",
        "net",
        "keys",
        "aead",
        "hll_count",
        "kll_quantiles",
        "ml",
    }
)

_BUILTIN_TVFS: FrozenSet[str] = frozenset(
    {
        "unnest",
        "appends",
        "changes",
        "gap_fill",
        "vector_search",
        "search",
        "range_sessionize",
    }
)

_NON_TABLE_FROM_FUNCTIONS: FrozenSet[str] = frozenset(
    {
        "extract",
        "trim",
        "substring",
    }
)

_FROM_CLAUSE_TERMINATORS: FrozenSet[str] = frozenset(
    {
        "where",
        "group",
        "having",
        "qualify",
        "window",
        "order",
        "limit",
        "offset",
        "union",
        "intersect",
        "except",
        "select",
        "set",
        "values",
        "into",
    }
)

_FORBIDDEN_STATEMENT_KEYWORDS: FrozenSet[str] = frozenset(
    {
        "drop",
        "truncate",
        "delete",
        "insert",
        "update",
        "merge",
        "alter",
        "grant",
        "revoke",
        "call",
        "begin",
        "declare",
    }
)

_TABLE_PREFIX_SKIP_KEYWORDS: FrozenSet[str] = frozenset(
    {
        "create",
        "replace",
        "temp",
        "temporary",
        "drop",
        "truncate",
        "alter",
        "external",
        "snapshot",
    }
)

_CTAS_PRE_AS_CLAUSES: FrozenSet[str] = frozenset(
    {
        "default",
        "collate",
        "partition",
        "cluster",
        "options",
    }
)


class SQLDryRunPolicyError(PermissionError):
    """Raised when a SQL script violates dry-run project/dataset/statement policy."""


class SQLDryRunSyntaxError(ValueError):
    """Raised when a SQL script is empty, oversized, or lexically malformed."""


class SQLDryRunConfigError(ValueError):
    """Raised when the server's allowed-dataset configuration is invalid."""


@dataclass(frozen=True)
class _Token:
    kind: str  # IDENT, BACKTICK, STRING, NUMBER, PUNCT
    value: str
    start: int
    end: int

    @property
    def upper(self) -> str:
        return self.value.upper() if self.kind == "IDENT" else ""

    @property
    def lower(self) -> str:
        return self.value.lower() if self.kind == "IDENT" else ""


def get_allowed_datasets(
    env_var: str = "GEN_AI_ALLOWED_DATASETS",
    explicit: Optional[Iterable[str]] = None,
) -> FrozenSet[str]:
    """Return validated allowed BigQuery dataset IDs (fail-closed default)."""
    if explicit is not None:
        raw_items = list(explicit)
        if not raw_items:
            raise SQLDryRunConfigError("Allowed dataset list must not be empty.")
    else:
        raw_env = os.environ.get(env_var, "")
        if not raw_env.strip():
            return DEFAULT_ALLOWED_DATASETS
        raw_items = [part.strip() for part in raw_env.split(",") if part.strip()]
        if not raw_items:
            return DEFAULT_ALLOWED_DATASETS

    validated = set()
    for item in raw_items:
        if not isinstance(item, str):
            raise SQLDryRunConfigError(
                f"Invalid dataset entry in {env_var}: expected string."
            )
        ds = item.strip()
        if not _DATASET_NAME_RE.fullmatch(ds):
            raise SQLDryRunConfigError(
                f"Invalid dataset name in {env_var}: {ds!r}."
            )
        validated.add(ds)

    return frozenset(validated)


def _tokenize_sql(sql: str) -> List[_Token]:
    """Tokenize BigQuery Standard SQL, failing closed on unclosed literals/comments."""
    tokens: List[_Token] = []
    n = len(sql)
    i = 0

    while i < n:
        ch = sql[i]

        if ch.isspace():
            i += 1
            continue

        # Single-line comments: -- ... or # ...
        if (ch == "-" and i + 1 < n and sql[i + 1] == "-") or ch == "#":
            while i < n and sql[i] != "\n":
                i += 1
            continue

        # Block comment: /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            closed = False
            while i < n:
                if sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    i += 2
                    closed = True
                    break
                i += 1
            if not closed:
                raise SQLDryRunSyntaxError("Unclosed block comment in SQL script.")
            continue

        # Optional string prefix: r, b, rb, br (case-insensitive) directly before quote
        prefix_len = 0
        if ch in ("r", "R", "b", "B"):
            if i + 2 < n and sql[i + 1] in ("r", "R", "b", "B") and sql[i].lower() != sql[i + 1].lower():
                if sql[i + 2] in ("'", '"'):
                    prefix_len = 2
            if prefix_len == 0 and i + 1 < n and sql[i + 1] in ("'", '"'):
                prefix_len = 1

        if prefix_len > 0 or ch in ("'", '"'):
            start = i
            i += prefix_len
            quote = sql[i]
            triple = i + 2 < n and sql[i : i + 3] == quote * 3
            delim = quote * 3 if triple else quote
            i += len(delim)
            closed = False
            while i < n:
                if sql[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if sql[i : i + len(delim)] == delim:
                    i += len(delim)
                    closed = True
                    break
                if not triple and sql[i] == "\n":
                    raise SQLDryRunSyntaxError(
                        "Unterminated string literal in SQL script."
                    )
                i += 1
            if not closed:
                raise SQLDryRunSyntaxError("Unterminated string literal in SQL script.")
            tokens.append(_Token("STRING", "''", start, i))
            continue

        # Backtick-quoted identifier
        if ch == "`":
            start = i
            i += 1
            content_start = i
            closed = False
            while i < n:
                if sql[i] == "\\":
                    raise SQLDryRunSyntaxError(
                        "Backslash escape inside backtick identifier is not allowed."
                    )
                if sql[i] == "`":
                    content = sql[content_start:i]
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                raise SQLDryRunSyntaxError(
                    "Unterminated backtick identifier in SQL script."
                )
            if not content or any(c.isspace() or ord(c) < 32 for c in content):
                raise SQLDryRunSyntaxError(
                    "Backtick identifiers must be non-empty and must not contain whitespace or control characters."
                )
            tokens.append(_Token("BACKTICK", content, start, i))
            continue

        # System variable prefix @@
        if ch == "@" and i + 1 < n and sql[i + 1] == "@":
            tokens.append(_Token("PUNCT", "@@", i, i + 2))
            i += 2
            continue

        # Identifier
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(_Token("IDENT", sql[start:i], start, i))
            continue

        # Numeric literal
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(_Token("NUMBER", sql[start:i], start, i))
            continue

        # Single punctuation/operator character
        tokens.append(_Token("PUNCT", ch, i, i + 1))
        i += 1

    return tokens


def _check_single_statement(tokens: List[_Token]) -> List[_Token]:
    """Reject empty or multi-statement SQL and strip an optional trailing semicolon."""
    if not tokens:
        raise SQLDryRunSyntaxError("SQL script is empty.")

    trimmed = list(tokens)
    while trimmed and trimmed[-1].kind == "PUNCT" and trimmed[-1].value == ";":
        trimmed.pop()
    if not trimmed:
        raise SQLDryRunSyntaxError("SQL script is empty.")

    for tok in trimmed:
        if tok.kind == "PUNCT" and tok.value == ";":
            raise SQLDryRunPolicyError(
                "Multi-statement SQL scripts are not permitted for dry-run validation."
            )
    return trimmed


def _is_relation_segment(tok: _Token) -> bool:
    return tok.kind in ("IDENT", "BACKTICK", "NUMBER")


def _consume_relation_path(
    tokens: List[_Token], start_idx: int
) -> Tuple[Optional[str], int]:
    """Consume a BigQuery relation path (including contiguous hyphenated project IDs).

    Returns ``(joined_path, next_index)`` or ``(None, start_idx)`` if ``start_idx``
    does not begin a relation path.
    """
    n = len(tokens)
    if start_idx >= n or tokens[start_idx].kind not in ("IDENT", "BACKTICK"):
        return None, start_idx

    parts: List[str] = []
    i = start_idx

    while i < n:
        tok = tokens[i]
        if tok.kind == "BACKTICK":
            parts.append(tok.value)
            i += 1
        elif tok.kind == "IDENT" or (tok.kind == "NUMBER" and parts):
            seg = tok.value
            prev_end = tok.end
            i += 1
            # Join contiguous hyphenated unquoted segments (e.g. my-proj-123, region-us)
            while (
                i + 1 < n
                and tokens[i].kind == "PUNCT"
                and tokens[i].value == "-"
                and tokens[i].start == prev_end
                and _is_relation_segment(tokens[i + 1])
                and tokens[i + 1].start == tokens[i].end
            ):
                seg += "-" + tokens[i + 1].value
                prev_end = tokens[i + 1].end
                i += 2
            # Optional contiguous partition/snapshot decorator or wildcard suffix on table segment
            if (
                i < n
                and tokens[i].kind == "PUNCT"
                and tokens[i].value == "*"
                and tokens[i].start == prev_end
            ):
                seg += "*"
                prev_end = tokens[i].end
                i += 1
            elif (
                i + 1 < n
                and tokens[i].kind == "PUNCT"
                and tokens[i].value in ("$", "@")
                and tokens[i].start == prev_end
                and _is_relation_segment(tokens[i + 1])
                and tokens[i + 1].start == tokens[i].end
            ):
                seg += tokens[i].value + tokens[i + 1].value
                prev_end = tokens[i + 1].end
                i += 2
            parts.append(seg)
        else:
            break

        # Continue across '.' or ':' separators
        if i + 1 < n and tokens[i].kind == "PUNCT" and tokens[i].value in (".", ":"):
            sep = tokens[i].value
            if tokens[i + 1].kind in ("IDENT", "BACKTICK", "NUMBER"):
                parts.append(sep)
                i += 1
                continue
            if sep == "." and tokens[i + 1].kind == "PUNCT" and tokens[i + 1].value == "*":
                parts.append(".")
                parts.append("*")
                i += 2
                break
        break

    if not parts:
        return None, start_idx
    return "".join(parts), i


def _check_metadata_segments(path: str) -> None:
    """Reject INFORMATION_SCHEMA, system tables, and region-* qualifiers."""
    for seg in re.split(r"[.:]", path):
        seg_lower = seg.lower()
        if (
            seg_lower in _BLOCKED_METADATA_SEGMENTS
            or seg_lower.startswith("region-")
            or seg_lower.startswith("__")
        ):
            raise SQLDryRunPolicyError(
                "References to INFORMATION_SCHEMA, regional qualifiers, or system tables are not permitted."
            )


def _validate_relation_reference(
    path: str,
    project_id: str,
    allowed_datasets: FrozenSet[str],
    allow_unqualified: bool = True,
) -> None:
    """Validate that a relation path targets only ``project_id`` and an allowlisted dataset."""
    _check_metadata_segments(path)

    if "." not in path and ":" not in path:
        if not allow_unqualified:
            raise SQLDryRunPolicyError(
                f"Unqualified table reference {path!r} is not permitted here."
            )
        return

    project_clean = project_id.strip()
    if not project_clean:
        raise SQLDryRunConfigError("PROJECT_ID must be configured for SQL validation.")
    project_lower = project_clean.lower()

    dataset: str
    table: str

    if ":" in path:
        if ":" in project_clean:
            # Domain-scoped project ID (e.g. example.com:my-proj.ds.tbl or example.com:my-proj:ds.tbl)
            if path.lower().startswith(f"{project_lower}.") or path.lower().startswith(
                f"{project_lower}:"
            ):
                rest = path[len(project_clean) + 1 :]
            else:
                raise SQLDryRunPolicyError(
                    "Cross-project BigQuery references are not permitted."
                )
            if ":" in rest:
                raise SQLDryRunPolicyError(
                    f"Invalid BigQuery table reference: {path!r}."
                )
            rest_parts = rest.split(".")
            if len(rest_parts) != 2:
                raise SQLDryRunPolicyError(
                    f"Invalid BigQuery table reference: {path!r}."
                )
            dataset, table = rest_parts
        else:
            proj_part, rest = path.split(":", 1)
            if ":" in rest:
                raise SQLDryRunPolicyError(
                    "Cross-project or malformed BigQuery reference is not permitted."
                )
            if proj_part.lower() != project_lower:
                raise SQLDryRunPolicyError(
                    "Cross-project BigQuery references are not permitted."
                )
            rest_parts = rest.split(".")
            if len(rest_parts) != 2:
                raise SQLDryRunPolicyError(
                    f"Invalid BigQuery table reference: {path!r}."
                )
            dataset, table = rest_parts
    else:
        parts = path.split(".")
        if len(parts) == 2:
            dataset, table = parts
        elif len(parts) == 3:
            proj_part, dataset, table = parts
            if proj_part.lower() != project_lower:
                raise SQLDryRunPolicyError(
                    "Cross-project BigQuery references are not permitted."
                )
        else:
            raise SQLDryRunPolicyError(
                f"Invalid or over-qualified BigQuery table reference: {path!r}."
            )

    if not _DATASET_NAME_RE.fullmatch(dataset):
        raise SQLDryRunPolicyError(f"Invalid BigQuery dataset identifier: {dataset!r}.")
    if dataset not in allowed_datasets:
        raise SQLDryRunPolicyError(
            f"Dataset '{dataset}' is not permitted for SQL dry-run validation."
        )
    if not _TABLE_NAME_RE.fullmatch(table):
        raise SQLDryRunPolicyError(f"Invalid BigQuery table identifier: {table!r}.")


def _check_statement_header_and_ctas(
    tokens: List[_Token],
    project_id: str,
    allowed_datasets: FrozenSet[str],
) -> int:
    """Validate allowed top-level statement form and return index where body starts."""
    first = tokens[0]
    if first.kind == "PUNCT" and first.value == "(":
        j = 0
        while j < len(tokens) and tokens[j].kind == "PUNCT" and tokens[j].value == "(":
            j += 1
        if j < len(tokens) and tokens[j].upper in ("SELECT", "WITH"):
            return 0
        raise SQLDryRunPolicyError(
            "Only SELECT, WITH, or CREATE TABLE AS SELECT statements are permitted for dry-run validation."
        )

    if first.upper in ("SELECT", "WITH"):
        return 0

    if first.upper != "CREATE":
        raise SQLDryRunPolicyError(
            "Only SELECT, WITH, or CREATE TABLE AS SELECT statements are permitted for dry-run validation."
        )

    # Validate strict CTAS header:
    # CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <dest> [pre-AS clauses] AS <SELECT|WITH|(>
    i = 1
    n = len(tokens)
    is_temp = False

    if i + 1 < n and tokens[i].upper == "OR" and tokens[i + 1].upper == "REPLACE":
        i += 2
    if i < n and tokens[i].upper in ("TEMP", "TEMPORARY"):
        is_temp = True
        i += 1
    if i >= n or tokens[i].upper != "TABLE":
        raise SQLDryRunPolicyError(
            "Only CREATE TABLE AS SELECT statements are permitted for CREATE dry runs."
        )
    i += 1
    if (
        i + 2 < n
        and tokens[i].upper == "IF"
        and tokens[i + 1].upper == "NOT"
        and tokens[i + 2].upper == "EXISTS"
    ):
        i += 3

    dest_ref, next_i = _consume_relation_path(tokens, i)
    if not dest_ref:
        raise SQLDryRunSyntaxError("Missing destination table in CREATE TABLE statement.")

    _validate_relation_reference(
        dest_ref,
        project_id=project_id,
        allowed_datasets=allowed_datasets,
        allow_unqualified=True,
    )
    _ = is_temp  # Temp and unqualified target names both checked safely above.
    i = next_i

    # Scan pre-AS clauses (column schema parens, PARTITION BY, CLUSTER BY, DEFAULT COLLATE, OPTIONS)
    depth = 0
    as_idx: Optional[int] = None
    first_pre_as_checked = False
    while i < n:
        tok = tokens[i]
        if tok.kind == "PUNCT" and tok.value == "(":
            first_pre_as_checked = True
            depth += 1
            i += 1
            continue
        if tok.kind == "PUNCT" and tok.value == ")":
            depth -= 1
            if depth < 0:
                raise SQLDryRunSyntaxError("Unbalanced parentheses in CREATE TABLE header.")
            i += 1
            continue
        if depth == 0 and tok.upper == "AS":
            as_idx = i
            break
        if depth == 0 and not first_pre_as_checked:
            if tok.lower not in _CTAS_PRE_AS_CLAUSES:
                raise SQLDryRunPolicyError(
                    "Only CREATE TABLE ... AS SELECT/WITH statements are permitted for dry-run validation."
                )
            first_pre_as_checked = True
        i += 1

    if as_idx is None or as_idx + 1 >= n:
        raise SQLDryRunPolicyError(
            "Only CREATE TABLE ... AS SELECT/WITH statements are permitted for dry-run validation."
        )

    body_start = as_idx + 1
    k = body_start
    while k < n and tokens[k].kind == "PUNCT" and tokens[k].value == "(":
        k += 1
    if k >= n or tokens[k].upper not in ("SELECT", "WITH"):
        raise SQLDryRunPolicyError(
            "CREATE TABLE AS body must start with SELECT or WITH."
        )

    return body_start


def _check_disallowed_constructs(tokens: List[_Token], scan_start: int) -> None:
    """Reject scripting, DDL/DML, dynamic SQL, and external federated queries."""
    n = len(tokens)
    for i in range(scan_start, n):
        tok = tokens[i]
        prev = tokens[i - 1] if i > 0 else None
        prev_is_dot = prev is not None and prev.kind == "PUNCT" and prev.value == "."

        if tok.kind == "PUNCT" and tok.value == "@@":
            raise SQLDryRunPolicyError(
                "BigQuery system variables (@@) are not permitted in dry-run validation."
            )

        if tok.kind != "IDENT" or prev_is_dot:
            continue

        word = tok.lower
        next_tok = tokens[i + 1] if i + 1 < n else None

        if word == "create":
            raise SQLDryRunPolicyError(
                "Additional CREATE statements are not permitted in dry-run validation."
            )
        if word == "execute" and next_tok is not None and next_tok.lower == "immediate":
            raise SQLDryRunPolicyError(
                "EXECUTE IMMEDIATE is not permitted in dry-run validation."
            )
        if word == "export" and next_tok is not None and next_tok.lower == "data":
            raise SQLDryRunPolicyError(
                "EXPORT DATA is not permitted in dry-run validation."
            )
        if word == "load" and next_tok is not None and next_tok.lower == "data":
            raise SQLDryRunPolicyError(
                "LOAD DATA is not permitted in dry-run validation."
            )
        if word == "external_query" and next_tok is not None and next_tok.kind == "PUNCT" and next_tok.value == "(":
            raise SQLDryRunPolicyError(
                "EXTERNAL_QUERY is not permitted in dry-run validation."
            )
        if word in _FORBIDDEN_STATEMENT_KEYWORDS:
            raise SQLDryRunPolicyError(
                f"SQL construct '{tok.upper}' is not permitted in dry-run validation."
            )


def _check_global_backstops(
    tokens: List[_Token],
    project_id: str,
    allowed_datasets: FrozenSet[str],
) -> None:
    """Block any metadata identifier anywhere and check fully-qualified backticked IDs."""
    for tok in tokens:
        if tok.kind in ("IDENT", "BACKTICK"):
            _check_metadata_segments(tok.value)
        if tok.kind == "BACKTICK" and (":" in tok.value or tok.value.count(".") >= 2):
            _validate_relation_reference(
                tok.value,
                project_id=project_id,
                allowed_datasets=allowed_datasets,
                allow_unqualified=False,
            )


def _extract_and_validate_references(
    tokens: List[_Token],
    scan_start: int,
    project_id: str,
    allowed_datasets: FrozenSet[str],
) -> None:
    """Walk the token stream and validate every table, model, and qualified routine ref."""
    n = len(tokens)
    depth = 0
    # Stack of paren scopes: "normal" | "non_table_from_fn" | "paren_join"
    paren_stack: List[str] = []
    # Map paren depth -> whether we are currently inside a FROM clause at that depth
    from_clause_depths: set[int] = set()

    def _consume_table_factor(idx: int) -> int:
        """Consume one table factor starting at ``idx`` (after FROM, JOIN, or comma)."""
        nonlocal depth
        while idx < n and tokens[idx].lower == "lateral":
            idx += 1
        if idx >= n:
            return idx

        tok = tokens[idx]
        if tok.kind == "PUNCT" and tok.value == "(":
            # Distinguish subquery `(SELECT ...)` / `(WITH ...)` from parenthesized join `(a JOIN b ...)`
            k = idx
            while k < n and tokens[k].kind == "PUNCT" and tokens[k].value == "(":
                k += 1
            if k < n and tokens[k].upper in ("SELECT", "WITH"):
                # Normal loop will descend into the subquery and inspect its FROM clauses.
                return idx
            # Parenthesized join expression: push scopes for each opening paren and parse first factor
            while idx < n and tokens[idx].kind == "PUNCT" and tokens[idx].value == "(":
                depth += 1
                paren_stack.append("paren_join")
                from_clause_depths.add(depth)
                idx += 1
            return _consume_table_factor(idx)

        # Built-in unqualified TVF call like UNNEST(...), APPENDS(TABLE ...), etc.
        if (
            tok.kind == "IDENT"
            and tok.lower in _BUILTIN_TVFS
            and idx + 1 < n
            and tokens[idx + 1].kind == "PUNCT"
            and tokens[idx + 1].value == "("
        ):
            return idx + 1

        # Built-in 2-part ML TVF like ML.PREDICT(MODEL ..., TABLE ...)
        if (
            tok.kind == "IDENT"
            and tok.lower == "ml"
            and idx + 3 < n
            and tokens[idx + 1].kind == "PUNCT"
            and tokens[idx + 1].value == "."
            and tokens[idx + 2].kind == "IDENT"
            and tokens[idx + 3].kind == "PUNCT"
            and tokens[idx + 3].value == "("
        ):
            return idx + 3

        ref, next_idx = _consume_relation_path(tokens, idx)
        if ref:
            _validate_relation_reference(
                ref,
                project_id=project_id,
                allowed_datasets=allowed_datasets,
                allow_unqualified=True,
            )
            return next_idx
        return idx

    i = scan_start
    while i < n:
        tok = tokens[i]
        prev = tokens[i - 1] if i > 0 else None
        prev_is_dot = prev is not None and prev.kind == "PUNCT" and prev.value == "."

        if tok.kind == "PUNCT" and tok.value == "(":
            scope_kind = "normal"
            if prev is not None and prev.kind == "IDENT" and prev.lower in _NON_TABLE_FROM_FUNCTIONS:
                scope_kind = "non_table_from_fn"
            depth += 1
            paren_stack.append(scope_kind)
            i += 1
            continue

        if tok.kind == "PUNCT" and tok.value == ")":
            from_clause_depths.discard(depth)
            if not paren_stack:
                raise SQLDryRunSyntaxError("Unbalanced parentheses in SQL script.")
            paren_stack.pop()
            depth -= 1
            i += 1
            continue

        if depth in from_clause_depths:
            if tok.kind == "PUNCT" and tok.value == ",":
                i = _consume_table_factor(i + 1)
                continue
            if tok.kind == "IDENT" and not prev_is_dot and tok.lower in _FROM_CLAUSE_TERMINATORS:
                from_clause_depths.discard(depth)
                # Fall through so keywords like UNION / SELECT continue normally.

        if tok.kind == "IDENT" and not prev_is_dot:
            word = tok.lower

            if word == "from":
                in_non_table_fn = bool(paren_stack and paren_stack[-1] == "non_table_from_fn")
                if not in_non_table_fn:
                    from_clause_depths.add(depth)
                    i = _consume_table_factor(i + 1)
                    continue

            elif word == "join":
                from_clause_depths.add(depth)
                i = _consume_table_factor(i + 1)
                continue

            elif word == "table":
                prev_word = prev.lower if (prev is not None and prev.kind == "IDENT") else ""
                if prev_word not in _TABLE_PREFIX_SKIP_KEYWORDS:
                    ref, next_idx = _consume_relation_path(tokens, i + 1)
                    if ref:
                        _validate_relation_reference(
                            ref,
                            project_id=project_id,
                            allowed_datasets=allowed_datasets,
                            allow_unqualified=True,
                        )
                        i = next_idx
                        continue

            elif word == "model":
                ref, next_idx = _consume_relation_path(tokens, i + 1)
                if ref:
                    _validate_relation_reference(
                        ref,
                        project_id=project_id,
                        allowed_datasets=allowed_datasets,
                        allow_unqualified=True,
                    )
                    i = next_idx
                    continue

        # Check qualified routine / UDF calls: ds.fn(...) or proj.ds.fn(...)
        if tok.kind in ("IDENT", "BACKTICK") and not prev_is_dot:
            ref, next_idx = _consume_relation_path(tokens, i)
            if (
                ref
                and ("." in ref or ":" in ref)
                and next_idx < n
                and tokens[next_idx].kind == "PUNCT"
                and tokens[next_idx].value == "("
            ):
                parts = ref.split(".")
                if ":" not in ref and len(parts) == 2 and parts[0].lower() in _BUILTIN_ROUTINE_NAMESPACES:
                    i = next_idx
                    continue
                _validate_relation_reference(
                    ref,
                    project_id=project_id,
                    allowed_datasets=allowed_datasets,
                    allow_unqualified=False,
                )
                i = next_idx
                continue

        i += 1

    if depth != 0:
        raise SQLDryRunSyntaxError("Unbalanced parentheses in SQL script.")


def validate_dry_run_sql(
    sql_script: str,
    project_id: str,
    allowed_datasets: Optional[Iterable[str]] = None,
    env_var: str = "GEN_AI_ALLOWED_DATASETS",
) -> None:
    """Validate that a SQL script is safe to submit to BigQuery ``dry_run=True``.

    Raises:
        SQLDryRunSyntaxError: empty, oversized, control chars, or unbalanced/unclosed SQL.
        SQLDryRunConfigError: invalid server dataset allowlist or missing project_id.
        SQLDryRunPolicyError: cross-project ref, non-allowlisted dataset, metadata view,
            multi-statement script, or disallowed SQL construct.
    """
    if not isinstance(sql_script, str) or not sql_script.strip():
        raise SQLDryRunSyntaxError("SQL script is required.")
    if len(sql_script) > MAX_DRY_RUN_SQL_CHARS:
        raise SQLDryRunSyntaxError(
            f"SQL script exceeds maximum length of {MAX_DRY_RUN_SQL_CHARS} characters."
        )
    if _BIDI_AND_NUL_RE.search(sql_script):
        raise SQLDryRunSyntaxError("SQL script contains disallowed control characters.")

    datasets = get_allowed_datasets(env_var=env_var, explicit=allowed_datasets)
    if not isinstance(project_id, str) or not project_id.strip():
        raise SQLDryRunConfigError("PROJECT_ID must be configured for SQL validation.")

    tokens = _check_single_statement(_tokenize_sql(sql_script))
    _check_statement_header_and_ctas(tokens, project_id, datasets)
    scan_start = 1 if tokens[0].upper == "CREATE" else 0
    _check_disallowed_constructs(tokens, scan_start)
    _check_global_backstops(tokens, project_id, datasets)
    _extract_and_validate_references(tokens, scan_start, project_id, datasets)
