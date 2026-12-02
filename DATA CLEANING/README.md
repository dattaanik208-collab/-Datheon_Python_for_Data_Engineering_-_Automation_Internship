# CSV data cleaner

`data_cleaner.py` reads a CSV, applies the declared schema and cleanup rules,
removes duplicate records, and writes a JSON quality report. It writes the
cleaned CSV only when schema checks pass; validation failures are listed in
the report with CSV line numbers (header is line 1).

## Run

```powershell
python -m pip install pandas
python data_cleaner.py input.csv --schema schema.example.json --output cleaned.csv --report quality_report.json
```

Copy `schema.example.json` and edit its column names and rules for your file.
Supported types are `string`, `integer`, `number`, `currency`, `date`, and
`boolean`. Dates use the optional Python `strptime` format string in `format`;
set one to avoid ambiguous date interpretation. Currency values accept common
symbols and comma grouping (for example `$1,234.50`, `INR 250`, or `(€25.00)`);
ambiguous decimal conventions are rejected. Common empty and null-like strings
become missing values.

Column options include `required`, `fillna`, `min`, `max`, and `allowed`.
`dedupe_keys` is a list of column names; the first row for each key is kept.
Set `allow_extra_columns` to `true` if source columns outside the schema should
be retained. The command can override the schema keys with
`--dedupe-keys id,date`.

Exit codes: `0` means the cleaned file was written; `1` means row validation
errors were found; `2` means the input or schema could not be processed.
