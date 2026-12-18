"""SRU and the MDSConnect snapshot are two channels of one catalog (ADR-017)."""

from pyspark.sql import functions as F

from lakehouse.bronze.marcxml import read_pages
from lakehouse.bronze.transform import to_bronze
from lakehouse.extract.marc21 import to_marcxml
from lakehouse.silver.marc import normalized_lccn
from lakehouse.silver.transform import to_silver
from tests.extract.mds_fixtures import record

PERON_KEY = "50012535"  # the SRU fixture record 6490066, LCCN "   50012535 "


def mds_bronze(spark, tmp_path, records):
    folder = tmp_path / "landing" / "batch=mds-2016" / "part=01"
    folder.mkdir(parents=True)
    (folder / "page-000001.xml").write_bytes(to_marcxml(records))
    return to_bronze(read_pages(spark, str(tmp_path / "landing")))


def test_mds_pages_read_with_the_bronze_reader(spark, tmp_path):
    row = mds_bronze(spark, tmp_path, [record()]).first()

    assert (row.record_id, row.batch, row.country, row.year) == (
        "   50012535 ",
        "mds-2016",
        None,
        None,
    )


def test_older_snapshot_version_loses_to_sru(spark, tmp_path, bronze):
    both = bronze.unionByName(mds_bronze(spark, tmp_path, [record(modified="20160101000000.0")]))

    rows = to_silver(both).where(F.col("record_key") == PERON_KEY).collect()

    assert len(rows) == 1
    assert (rows[0].channel, rows[0].record_id, rows[0].title) == (
        "sru",
        "6490066",
        "The voice of Peron",
    )
    assert rows[0].harvest_countries == ["AR"]


def test_newer_snapshot_version_wins_and_keeps_harvest_countries(spark, tmp_path, bronze):
    newer = record(modified="20260101000000.0", title="The voice of Peron (revised)")
    both = bronze.unionByName(mds_bronze(spark, tmp_path, [newer]))

    row = to_silver(both).where(F.col("record_key") == PERON_KEY).first()

    assert (row.channel, row.title) == ("mds", "The voice of Peron (revised)")
    assert row.harvest_countries == ["AR"]


def test_snapshot_only_record(spark, tmp_path):
    rec = record(lccn="   61012345 ", geo=("s-cl---", "s-ag---", "n-us---"))

    row = to_silver(mds_bronze(spark, tmp_path, [rec])).first()

    assert (row.record_key, row.channel, row.harvest_countries) == ("61012345", "mds", [])
    assert row.about_countries == ["AR", "CL"]


def test_normalized_lccn(spark):
    values = ["   50012535 ", "2001-12345", "sn 85-1234 /r86", "  ", None]
    df = spark.createDataFrame([(v,) for v in values], "v string")

    result = [r.n for r in df.select(normalized_lccn(F.col("v")).alias("n")).collect()]

    assert result == ["50012535", "2001012345", "sn85001234", None, None]
