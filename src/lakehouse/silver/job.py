"""Job entry point: lakehouse-silver.

Reads the rows appended to <catalog>.bronze.loc_records since the last run (Delta table as a
streaming source) and upserts them into <catalog>.silver.loc_records, one micro-batch at a time.
`foreachBatch` is what allows a MERGE, which plain streaming writes (append only) cannot do.
"""

import argparse
import shutil

from pyspark.sql import DataFrame, SparkSession

from lakehouse.bronze.transform import BRONZE_DOC
from lakehouse.catalog import apply_comments
from lakehouse.silver.merge import merge_into
from lakehouse.silver.transform import SILVER_DOC, to_silver


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upsert bronze LoC records into silver.")
    parser.add_argument("--catalog", required=True, help="environment catalog: dev, qa or prod")
    return parser.parse_args(argv)


KEY_COLUMN = "record_key"  # ADR-017: silver keyed on the normalized LCCN


def needs_rebuild(spark: SparkSession, table: str) -> bool:
    """True for a silver table from before ADR-017 (keyed on record_id)."""
    return spark.catalog.tableExists(table) and KEY_COLUMN not in spark.table(table).columns


def rebuild(spark: SparkSession, table: str, checkpoint: str) -> None:
    """Drop silver and its checkpoint, so the stream replays bronze from the start.

    Safe because bronze keeps every record as received: silver is derived data.
    """
    print(f"{table} has no {KEY_COLUMN} column: rebuilding it from bronze (ADR-017)")
    spark.sql(f"DROP TABLE {table}")
    shutil.rmtree(checkpoint, ignore_errors=True)  # Volumes are mounted as files on Databricks


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    source = BRONZE_DOC.full_name(args.catalog)
    table = SILVER_DOC.full_name(args.catalog)
    checkpoint = f"/Volumes/{args.catalog}/silver/checkpoints/loc_records"

    def upsert(batch: DataFrame, _batch_id: int) -> None:
        merge_into(to_silver(batch), table)

    spark = SparkSession.builder.getOrCreate()
    if needs_rebuild(spark, table):
        rebuild(spark, table, checkpoint)
    query = (
        spark.readStream.table(source)
        .writeStream.foreachBatch(upsert)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    if spark.catalog.tableExists(table):
        apply_comments(spark, table, SILVER_DOC)


if __name__ == "__main__":
    main()
