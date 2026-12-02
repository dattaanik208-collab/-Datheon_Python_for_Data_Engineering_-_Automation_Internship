# Relational Database Auto Ingestion & Upsert Engine

A small Python loader that creates a products table and inserts or updates batches by `sku`. Each call to `upsert_many` is transactional: if a row fails, the whole call is rolled back.

## SQLite (no extra packages)

From this folder, run:

```powershell
python loader.py
```

This creates `ingestion.db`, loads two batches, and prints the verified rows. Run `python verify.py` to read the saved rows again.

## PostgreSQL (optional)

Install the driver and provide a database URL:

```powershell
python -m pip install -r requirements.txt
$env:DATABASE_URL = "postgresql://user:password@localhost:5432/mydb"
python loader.py
python verify.py
```

The PostgreSQL user must be allowed to connect and create a schema/table in the target database. Set `DATABASE_URL` in your environment or pass `--database-url` to `loader.py`.

## Use the loader in your own code

```python
from loader import DatabaseLoader

rows = [
    {"sku": "A-1", "name": "Example", "price": 12.5,
     "updated_at": "2026-12-01T09:00:00+00:00"},
]

with DatabaseLoader("sqlite:///ingestion.db") as loader:
    loader.create_schema()  # no-op for SQLite; creates public schema on PostgreSQL
    loader.create_table()
    processed = loader.upsert_many(rows, batch_size=500)
    print(processed, loader.fetch_all())
```

Required fields are `sku`, `name`, `price`, and `updated_at`. The demo table has a primary key on `sku`, so later rows with that SKU update the existing record. Keep database credentials in environment variables rather than source files.
