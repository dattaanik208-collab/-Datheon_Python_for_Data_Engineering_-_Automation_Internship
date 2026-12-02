"""Run a small verification pass against the configured database."""

import os

from loader import DatabaseLoader


def main() -> None:
    database_url = os.getenv("DATABASE_URL", "sqlite:///ingestion.db")
    with DatabaseLoader(database_url) as loader:
        records = loader.fetch_all()
    print(f"Found {len(records)} product rows")
    for record in records:
        print(record)


if __name__ == "__main__":
    main()
