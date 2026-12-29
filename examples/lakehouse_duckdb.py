"""Real-world S3 / Object-Storage + DuckDB Lakehouse Pipeline Example.

Demonstrates a production-style Bronze -> Silver -> Gold data pipeline using:
- ``FsspecTarget`` for S3 / GCS / R2 / MinIO / local object storage
- A custom ``DuckDBPartitionTarget(gooigi.Target)`` for idempotent, atomic SQL
  table partitions (``DELETE`` + ``INSERT`` in a single transaction)
- ``TaskConfig(resources={"duckdb_writer": 1})`` to serialize single-writer
  commits against a shared DuckDB database across parallel DAGs and backfills
- ``Task.fingerprint()`` for cascading Parquet/table cache invalidation when
  transformation logic versions change
- ``gooigi.plan_task()`` dry-run preview before execution

Requirements:
    pip install "gooigi[storage]" duckdb
    # Add s3fs (for s3://) or gcsfs (for gs://) when targeting cloud buckets:
    pip install s3fs

Run locally (zero cloud credentials needed — uses local storage + DuckDB):
    uv run python examples/lakehouse_duckdb.py --date 2026-01-15

Preview the DAG without executing anything:
    gooigi plan examples.lakehouse_duckdb:PublishDailyRevenue \
      --param event_date=2026-01-15 \
      --param lake_uri=/tmp/gooigi-lakehouse \
      --param duckdb_path=/tmp/gooigi-lakehouse/analytics.duckdb

Run against an S3 bucket (with AWS credentials in env / IAM role):
    gooigi examples.lakehouse_duckdb:PublishDailyRevenue \
      --param event_date=2026-01-15 \
      --param lake_uri=s3://my-analytics-bucket/lake \
      --param duckdb_path=/mnt/shared/analytics.duckdb \
      --resource duckdb_writer=1
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import datetime
import importlib
import json
from pathlib import Path
import re
import tempfile
from typing import Any

import gooigi


def _require_duckdb() -> Any:
    try:
        return importlib.import_module("duckdb")
    except ImportError as err:
        raise RuntimeError(
            "This example requires 'duckdb'. Install with: pip install duckdb"
        ) from err


@dataclass(frozen=True)
class DuckDBPartitionTarget(gooigi.Target):
    """Warehouse-style SQL `Target` backed by a date-partitioned DuckDB table.

    Checks completeness by querying whether rows exist for `(event_date,
    pipeline_fingerprint)` so re-running after bumping a transform version
    recomputes cleanly without manual drops.
    """

    db_path: str
    table_name: str
    event_date: datetime.date
    fingerprint: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", self.table_name):
            raise ValueError(f"Invalid SQL table identifier: {self.table_name!r}")

    def exists(self) -> bool:
        db = _require_duckdb()
        if not Path(self.db_path).exists():
            return False
        with db.connect(self.db_path, read_only=True) as con:
            tbl = con.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = ?",
                [self.table_name],
            ).fetchone()
            if tbl is None:
                return False
            row = con.execute(
                f"SELECT 1 FROM {self.table_name} "
                "WHERE event_date = ? AND pipeline_fingerprint = ? LIMIT 1",
                [self.event_date, self.fingerprint],
            ).fetchone()
            return row is not None

    def replace_partition_from_parquet(self, parquet_path: str) -> int:
        """Atomically replace this `(event_date, fingerprint)` partition from Parquet."""
        db = _require_duckdb()
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with db.connect(self.db_path) as con:
            con.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.table_name} (
                    event_date DATE,
                    region VARCHAR,
                    order_count BIGINT,
                    gross_revenue_usd DOUBLE,
                    net_revenue_usd DOUBLE,
                    pipeline_fingerprint VARCHAR
                )
                """
            )
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(
                    f"DELETE FROM {self.table_name} "
                    "WHERE event_date = ? AND pipeline_fingerprint = ?",
                    [self.event_date, self.fingerprint],
                )
                con.execute(
                    f"""
                    INSERT INTO {self.table_name}
                    SELECT
                        CAST(event_date AS DATE),
                        region,
                        order_count,
                        gross_revenue_usd,
                        net_revenue_usd,
                        ? AS pipeline_fingerprint
                    FROM read_parquet(?)
                    """,
                    [self.fingerprint, parquet_path],
                )
                count_row = con.execute(
                    f"SELECT COUNT(*) FROM {self.table_name} "
                    "WHERE event_date = ? AND pipeline_fingerprint = ?",
                    [self.event_date, self.fingerprint],
                ).fetchone()
                con.execute("COMMIT")
                return int(count_row[0]) if count_row is not None else 0
            except BaseException:
                con.execute("ROLLBACK")
                raise


@dataclass(frozen=True)
class RawOrderEvents(gooigi.ExternalTask):
    """Bronze layer: raw order events landed upstream in S3/GCS or local lake storage."""

    event_date: datetime.date
    lake_uri: str

    def output(self) -> gooigi.FsspecTarget:
        return gooigi.FsspecTarget(
            f"{self.lake_uri.rstrip('/')}/bronze/orders/dt={self.event_date.isoformat()}/events.jsonl"
        )


@dataclass(frozen=True)
class CleanOrdersSilver(gooigi.Task):
    """Silver layer: validate, deduplicate, and write typed Parquet back to object storage."""

    event_date: datetime.date
    lake_uri: str
    transform_version: str = "1"
    config = gooigi.TaskConfig(
        max_attempts=3,
        non_retryable_error_types=("ValueError",),
    )

    def requires(self) -> gooigi.Task:
        return RawOrderEvents(event_date=self.event_date, lake_uri=self.lake_uri)

    def output(self) -> gooigi.FsspecTarget:
        return gooigi.FsspecTarget(
            f"{self.lake_uri.rstrip('/')}/silver/orders/"
            f"dt={self.event_date.isoformat()}/orders_{self.fingerprint()}.parquet"
        )

    def run(self) -> None:
        db = _require_duckdb()
        raw_target: gooigi.FsspecTarget = self.input()
        raw_bytes = raw_target.read_bytes()

        with tempfile.TemporaryDirectory(prefix="gooigi-silver-") as tmp_dir:
            tmp_in = Path(tmp_dir) / "raw.jsonl"
            tmp_out = Path(tmp_dir) / "silver.parquet"
            tmp_in.write_bytes(raw_bytes)

            with db.connect(":memory:") as con:
                con.execute(
                    """
                    COPY (
                        SELECT
                            order_id,
                            CAST(event_date AS DATE) AS event_date,
                            UPPER(TRIM(region)) AS region,
                            CAST(amount_usd AS DOUBLE) AS amount_usd,
                            CAST(COALESCE(discount_usd, 0.0) AS DOUBLE) AS discount_usd
                        FROM (
                            SELECT
                                *,
                                ROW_NUMBER() OVER (
                                    PARTITION BY order_id ORDER BY ingested_at DESC
                                ) AS rn
                            FROM read_json_auto(?)
                            WHERE status = 'completed' AND amount_usd > 0
                        )
                        WHERE rn = 1
                    ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
                    """,
                    [str(tmp_in), str(tmp_out)],
                )

            # Atomically upload Parquet to S3/GCS/local via FsspecTarget
            self.output().write_bytes(tmp_out.read_bytes())


@dataclass(frozen=True)
class AggregateDailyRevenueParquet(gooigi.Task):
    """Gold Parquet rollup: aggregate Silver orders by region."""

    event_date: datetime.date
    lake_uri: str
    transform_version: str = "1"
    config = gooigi.TaskConfig(max_attempts=3)

    def requires(self) -> gooigi.Task:
        return CleanOrdersSilver(
            event_date=self.event_date,
            lake_uri=self.lake_uri,
            transform_version=self.transform_version,
        )

    def output(self) -> gooigi.FsspecTarget:
        return gooigi.FsspecTarget(
            f"{self.lake_uri.rstrip('/')}/gold/daily_revenue/"
            f"dt={self.event_date.isoformat()}/revenue_{self.fingerprint()}.parquet"
        )

    def run(self) -> None:
        db = _require_duckdb()
        silver_target: gooigi.FsspecTarget = self.input()

        with tempfile.TemporaryDirectory(prefix="gooigi-gold-") as tmp_dir:
            tmp_in = Path(tmp_dir) / "silver.parquet"
            tmp_out = Path(tmp_dir) / "gold.parquet"
            tmp_in.write_bytes(silver_target.read_bytes())

            with db.connect(":memory:") as con:
                con.execute(
                    """
                    COPY (
                        SELECT
                            event_date,
                            region,
                            COUNT(*) AS order_count,
                            ROUND(SUM(amount_usd), 2) AS gross_revenue_usd,
                            ROUND(SUM(amount_usd - discount_usd), 2) AS net_revenue_usd
                        FROM read_parquet(?)
                        GROUP BY event_date, region
                        ORDER BY region
                    ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
                    """,
                    [str(tmp_in), str(tmp_out)],
                )

            self.output().write_bytes(tmp_out.read_bytes())


@dataclass(frozen=True)
class PublishDailyRevenue(gooigi.Task):
    """Load the Gold Parquet partition into a DuckDB analytics table atomically.

    Uses ``TaskConfig(resources={"duckdb_writer": 1})`` so concurrent daily
    backfills never contend on DuckDB's single-writer file lock.
    """

    event_date: datetime.date
    lake_uri: str
    duckdb_path: str
    transform_version: str = "1"
    config = gooigi.TaskConfig(
        resources={"duckdb_writer": 1},
        max_attempts=3,
    )

    def requires(self) -> gooigi.Task:
        return AggregateDailyRevenueParquet(
            event_date=self.event_date,
            lake_uri=self.lake_uri,
            transform_version=self.transform_version,
        )

    def output(self) -> DuckDBPartitionTarget:
        return DuckDBPartitionTarget(
            db_path=self.duckdb_path,
            table_name="daily_revenue",
            event_date=self.event_date,
            fingerprint=self.fingerprint(),
        )

    def run(self) -> None:
        gold_target: gooigi.FsspecTarget = self.input()
        with tempfile.TemporaryDirectory(prefix="gooigi-load-") as tmp_dir:
            tmp_parquet = Path(tmp_dir) / "gold.parquet"
            tmp_parquet.write_bytes(gold_target.read_bytes())
            rows = self.output().replace_partition_from_parquet(str(tmp_parquet))
            self.set_status_message(f"Loaded {rows} regional revenue rows")


def _seed_sample_bronze_events(lake_dir: Path, event_date: datetime.date) -> None:
    """Write realistic sample Bronze JSONL events when running locally."""
    bronze = RawOrderEvents(event_date=event_date, lake_uri=str(lake_dir)).output()
    if bronze.exists():
        return
    sample_events = [
        {
            "order_id": "ord-1001",
            "event_date": event_date.isoformat(),
            "region": "us-east",
            "amount_usd": 120.0,
            "discount_usd": 10.0,
            "status": "completed",
            "ingested_at": f"{event_date.isoformat()}T01:00:00Z",
        },
        {
            # Duplicate order_id with newer ingested_at -> Silver keeps this row
            "order_id": "ord-1001",
            "event_date": event_date.isoformat(),
            "region": "us-east",
            "amount_usd": 125.0,
            "discount_usd": 10.0,
            "status": "completed",
            "ingested_at": f"{event_date.isoformat()}T01:05:00Z",
        },
        {
            "order_id": "ord-1002",
            "event_date": event_date.isoformat(),
            "region": "eu-west",
            "amount_usd": 240.0,
            "discount_usd": 0.0,
            "status": "completed",
            "ingested_at": f"{event_date.isoformat()}T02:15:00Z",
        },
        {
            "order_id": "ord-1003",
            "event_date": event_date.isoformat(),
            "region": "us-east",
            "amount_usd": 85.0,
            "discount_usd": 5.0,
            "status": "refunded",
            "ingested_at": f"{event_date.isoformat()}T03:00:00Z",
        },
    ]
    bronze.write_text("\n".join(json.dumps(row) for row in sample_events) + "\n")


async def _run_demo(args: argparse.Namespace) -> None:
    from temporalio.testing import WorkflowEnvironment

    event_date = datetime.date.fromisoformat(args.date)
    lake_uri = args.lake_uri
    duckdb_path = args.duckdb_path

    if "://" not in lake_uri:
        _seed_sample_bronze_events(Path(lake_uri), event_date)

    root = PublishDailyRevenue(
        event_date=event_date,
        lake_uri=lake_uri,
        duckdb_path=duckdb_path,
        transform_version=args.transform_version,
    )

    print("=== Dry-Run Plan (before execution) ===")
    print(await gooigi.aplan_task(root))
    print()

    async with (
        await WorkflowEnvironment.start_local() as env,
        gooigi.create_worker(env.client, task_queue="lakehouse"),
    ):
        await gooigi.ensure_resource_manager(
            env.client,
            capacity={"duckdb_writer": 1},
            task_queue="lakehouse",
        )
        summary = await gooigi.run_task(
            env.client,
            root,
            options=gooigi.RunOptions(
                task_queue="lakehouse",
                resource_manager_id=gooigi.DEFAULT_RESOURCE_MANAGER_ID,
            ),
        )
        print(summary.format())

    db = _require_duckdb()
    with db.connect(duckdb_path, read_only=True) as con:
        rows = con.execute(
            "SELECT event_date, region, order_count, gross_revenue_usd, net_revenue_usd "
            "FROM daily_revenue WHERE event_date = ? ORDER BY region",
            [event_date],
        ).fetchall()
    print("\n=== DuckDB daily_revenue rows ===")
    for row in rows:
        print(f"  {row}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Gooigi S3/Object-Storage + DuckDB lakehouse example."
    )
    parser.add_argument(
        "--date", default="2026-01-15", help="Partition date (YYYY-MM-DD)."
    )
    parser.add_argument(
        "--lake-uri",
        default="/tmp/gooigi-lakehouse",
        help="Object store URI (e.g. s3://my-bucket/lake) or local directory.",
    )
    parser.add_argument(
        "--duckdb-path",
        default="/tmp/gooigi-lakehouse/analytics.duckdb",
        help="Path to the target DuckDB database file.",
    )
    parser.add_argument(
        "--transform-version",
        default="1",
        help="Bump to trigger cascading fingerprint invalidation across Silver & Gold.",
    )
    asyncio.run(_run_demo(parser.parse_args()))


if __name__ == "__main__":
    main()
