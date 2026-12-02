# Scheduled ETL Pipeline with Email Alerts

This project reads `data/input.csv`, cleans the rows, removes blank and duplicate records, and loads the result to both `output/transformed.csv` and `output/etl_results.db` (SQLite). Each run is written to `logs/etl_pipeline.log`. When SMTP settings are supplied, it emails a success or failure summary.

## Run once

From this folder, install the one scheduling dependency and run:

```powershell
python -m pip install -r requirements.txt
python etl_pipeline.py --once
```

The `--once` command uses Python's standard library only; installing `requirements.txt` is needed for the built-in scheduler.

## Run on a schedule

Keep the process running (it runs once at startup, then repeats hourly by default):

```powershell
python etl_pipeline.py
```

Set a different interval with `python etl_pipeline.py --interval-minutes 30`, or set `ETL_INTERVAL_MINUTES`. For a machine-managed schedule, Windows Task Scheduler or cron can invoke `python etl_pipeline.py --once` at the desired times. The machine must be awake and Python available at the scheduled time.

## Configure email

Copy `.env.example` as a reference and set the listed values in the environment used to launch Python. The script does not read `.env` files automatically. In PowerShell, for the current terminal session:

```powershell
$env:SMTP_HOST = "smtp.your-provider.example"
$env:SMTP_PORT = "587"
$env:SMTP_USE_SSL = "false"
$env:SMTP_USERNAME = "your-account"
$env:SMTP_PASSWORD = "your-app-password"
$env:EMAIL_FROM = "etl@your-domain.example"
$env:EMAIL_TO = "you@your-domain.example"
python etl_pipeline.py --once
```

Use the SMTP server and authentication method provided by your email provider. Keep the password private; use an app password if your provider requires one. Multiple recipients can be separated with commas. Port 587 uses STARTTLS; set `SMTP_USE_SSL=true` for an SSL SMTP endpoint such as port 465.

## Configure files

Set `ETL_INPUT_FILE`, `ETL_OUTPUT_DIR`, `ETL_LOG_DIR`, and optionally `ETL_SQLITE_FILE`, `ETL_OUTPUT_CSV`, and `ETL_TABLE_NAME` before starting the program. Defaults are relative to this project folder. The CSV must have a header row. Header names are lowercased and converted to underscore-separated names. SQLite values are stored as text, and each run replaces the configured table contents with the latest result.
