"""Export SQL Server tables to Parquet (thin wrapper over etl_studio.devtools.parquet_export)."""

from etl_studio.devtools.parquet_export import main

if __name__ == "__main__":
    raise SystemExit(main())
