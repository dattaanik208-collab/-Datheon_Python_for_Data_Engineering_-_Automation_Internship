#!/usr/bin/env python3
"""Clean a CSV using a JSON schema and write a quality report.

Example:
    python data_cleaner.py input.csv --schema schema.json \
        --output cleaned.csv --report quality_report.json

The schema format is documented in schema.example.json. Validation errors are
reported together and prevent the cleaned CSV from being written.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd


NULL_TOKENS = {"", "na", "n/a", "nan", "null", "none", "<na>"}
SUPPORTED_TYPES = {"string", "integer", "number", "boolean", "date"}


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read JSON file {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return value


def normalize_nulls(frame: pd.DataFrame) -> pd.DataFrame:
    """Treat common text null markers as missing, without altering other text."""
    result = frame.copy()
    for column in result.select_dtypes(include=["object", "string"]).columns:
        text = result[column].astype("string").str.strip()
        result[column] = text.mask(text.str.casefold().isin(NULL_TOKENS), pd.NA)
    return result


def parse_currency(value: Any) -> Any:
    """Convert currency-like values to decimal numbers; preserve missing values."""
    if pd.isna(value):
        return pd.NA
    text = str(value).strip()
    if not text:
        return pd.NA
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1].strip()
    # Remove currency symbols/codes and grouping separators; only a plain
    # signed decimal remains valid. This intentionally rejects ambiguous
    # locale formats such as 1.234,56 instead of guessing.
    text = re.sub(r"[\s,$€£¥₹]", "", text)
    text = re.sub(r"^[A-Za-z]{3}", "", text)
    text = re.sub(r"[A-Za-z]{3}$", "", text)
    if not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)", text):
        raise ValueError(f"invalid currency value {value!r}")
    number = float(text)
    return -abs(number) if negative else number


def parse_boolean(value: Any) -> Any:
    if pd.isna(value):
        return pd.NA
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().casefold()
    if normalized in {"true", "t", "yes", "y", "1"}:
        return True
    if normalized in {"false", "f", "no", "n", "0"}:
        return False
    raise ValueError(f"invalid boolean value {value!r}")


def clean_column(series: pd.Series, name: str, spec: dict[str, Any]) -> tuple[pd.Series, list[dict[str, Any]]]:
    errors: list[dict[str, Any]] = []
    kind = spec.get("type", "string")
    date_format = spec.get("format")

    if kind == "currency":
        converted: list[Any] = []
        for index, value in series.items():
            try:
                converted.append(parse_currency(value))
            except ValueError as exc:
                converted.append(pd.NA)
                errors.append({"column": name, "row": int(index) + 2, "value": str(value), "error": str(exc)})
        result = pd.Series(converted, index=series.index, dtype="Float64")
    elif kind == "number":
        result = pd.to_numeric(series, errors="coerce").astype("Float64")
        bad = series.notna() & result.isna()
        errors.extend({"column": name, "row": int(i) + 2, "value": str(series.loc[i]), "error": "invalid number"} for i in series.index[bad])
    elif kind == "integer":
        numeric = pd.to_numeric(series, errors="coerce")
        bad = series.notna() & (numeric.isna() | (numeric % 1 != 0))
        errors.extend({"column": name, "row": int(i) + 2, "value": str(series.loc[i]), "error": "invalid integer"} for i in series.index[bad])
        result = numeric.astype("Int64")
    elif kind == "date":
        # format is recommended for predictable parsing, e.g. %Y-%m-%d.
        parsed = pd.to_datetime(series, format=date_format, errors="coerce", utc=bool(spec.get("utc", False)))
        bad = series.notna() & parsed.isna()
        errors.extend({"column": name, "row": int(i) + 2, "value": str(series.loc[i]), "error": "invalid date"} for i in series.index[bad])
        result = parsed
    elif kind == "boolean":
        values: list[Any] = []
        for index, value in series.items():
            try:
                values.append(parse_boolean(value))
            except ValueError as exc:
                values.append(pd.NA)
                errors.append({"column": name, "row": int(index) + 2, "value": str(value), "error": str(exc)})
        result = pd.Series(values, index=series.index, dtype="boolean")
    elif kind == "string":
        result = series.astype("string").str.strip()
    else:
        raise ValueError(f"Unsupported type {kind!r} for column {name!r}; choose {sorted(SUPPORTED_TYPES | {'currency'})}")

    return result, errors


def clean_data(frame: pd.DataFrame, schema: dict[str, Any], dedupe_keys: list[str] | None = None) -> tuple[pd.DataFrame, dict[str, Any], list[str]]:
    columns = schema.get("columns")
    if not isinstance(columns, dict) or not columns:
        raise ValueError("Schema must define a non-empty 'columns' object")
    errors: list[dict[str, Any]] = []
    issues: list[str] = []
    original_rows = len(frame)
    missing_columns = sorted(set(columns) - set(frame.columns))
    unexpected = sorted(set(frame.columns) - set(columns))
    if missing_columns:
        issues.append(f"Missing schema columns: {', '.join(missing_columns)}")
    if unexpected and schema.get("allow_extra_columns", False) is False:
        issues.append(f"Unexpected columns: {', '.join(unexpected)}")
    if issues:
        return frame, {"input_rows": original_rows, "output_rows": original_rows, "errors": errors}, issues

    result = normalize_nulls(frame)
    before_missing = result.isna().sum().to_dict()
    for name, spec in columns.items():
        if not isinstance(spec, dict):
            raise ValueError(f"Schema for {name!r} must be an object")
        result[name], column_errors = clean_column(result[name], name, spec)
        errors.extend(column_errors)

        fill = spec.get("fillna")
        if fill is not None:
            try:
                result[name] = result[name].fillna(fill)
            except (TypeError, ValueError) as exc:
                issues.append(f"Invalid fillna value for {name!r}: {exc}")
        if spec.get("required", False):
            missing = result[name].isna()
            for index in result.index[missing]:
                errors.append({"column": name, "row": int(index) + 2, "value": None, "error": "required value is null"})
        if "min" in spec:
            invalid = result[name].notna() & (result[name] < spec["min"])
            for index in result.index[invalid]:
                errors.append({"column": name, "row": int(index) + 2, "value": str(result.at[index, name]), "error": f"below minimum {spec['min']}"})
        if "max" in spec:
            invalid = result[name].notna() & (result[name] > spec["max"])
            for index in result.index[invalid]:
                errors.append({"column": name, "row": int(index) + 2, "value": str(result.at[index, name]), "error": f"above maximum {spec['max']}"})
        allowed = spec.get("allowed")
        if allowed is not None:
            invalid = result[name].notna() & ~result[name].isin(allowed)
            for index in result.index[invalid]:
                errors.append({"column": name, "row": int(index) + 2, "value": str(result.at[index, name]), "error": "value not in allowed set"})

    keys = dedupe_keys if dedupe_keys is not None else schema.get("dedupe_keys", [])
    if not isinstance(keys, list) or any(key not in result.columns for key in keys):
        issues.append("dedupe_keys must be a list of existing column names")
    duplicates_removed = 0
    if keys and not issues:
        before = len(result)
        result = result.drop_duplicates(subset=keys, keep="first").copy()
        duplicates_removed = before - len(result)

    report = {
        "input_rows": original_rows,
        "output_rows": len(result),
        "rows_removed_as_duplicates": duplicates_removed,
        "missing_values_before_fill": {k: int(v) for k, v in before_missing.items() if v},
        "missing_values_after_cleaning": {k: int(v) for k, v in result.isna().sum().to_dict().items() if v},
        "validation_error_count": len(errors),
        "validation_errors": errors,
        "dedupe_keys": keys,
    }
    return result, report, issues


def json_default(value: Any) -> str:
    if pd.isna(value):
        return None  # type: ignore[return-value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="Input CSV file")
    parser.add_argument("--schema", required=True, type=Path, help="JSON schema and cleaning rules")
    parser.add_argument("--output", type=Path, default=Path("cleaned.csv"), help="Output CSV path (default: cleaned.csv)")
    parser.add_argument("--report", type=Path, default=Path("quality_report.json"), help="Quality report path")
    parser.add_argument("--dedupe-keys", help="Comma-separated dedupe columns; overrides schema setting")
    args = parser.parse_args()
    try:
        schema = read_json(args.schema)
        frame = pd.read_csv(args.input, dtype="string", keep_default_na=False, na_filter=False)
        frame = frame.replace({"": pd.NA})
        keys = [key.strip() for key in args.dedupe_keys.split(",") if key.strip()] if args.dedupe_keys is not None else None
        cleaned, report, issues = clean_data(frame, schema, keys)
        args.report.write_text(json.dumps(report, indent=2, default=json_default), encoding="utf-8")
        if issues:
            print("Schema error(s): " + "; ".join(issues), file=sys.stderr)
            return 2
        if report.get("validation_error_count", 0):
            print(f"Found {report['validation_error_count']} validation error(s); see {args.report}. No cleaned CSV written.", file=sys.stderr)
            return 1
        cleaned.to_csv(args.output, index=False, date_format="%Y-%m-%dT%H:%M:%S%z")
        print(f"Cleaned {report['input_rows']} rows to {args.output}; quality report: {args.report}")
        return 0
    except (OSError, ValueError, pd.errors.ParserError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
