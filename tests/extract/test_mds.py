import gzip
import json
from pathlib import Path

import pytest

from lakehouse.extract.marc21 import encode_record
from lakehouse.extract.mds import MdsSourceConfig, download, load_parts
from lakehouse.extract.mds_cli import parse_parts
from lakehouse.extract.storage import LocalStorage
from tests.extract.mds_fixtures import record, unrelated

CONFIG = MdsSourceConfig.load(Path("sources/loc_mds.yml"))


def test_config_points_to_the_shared_landing_volume():
    assert CONFIG.volume_path("dev") == "/Volumes/dev/landing/loc_sru"
    assert (CONFIG.batch, CONFIG.parts, CONFIG.page_size) == ("mds-2016", 43, 1000)


@pytest.mark.parametrize(
    "rec, kept",
    [
        (record(pub_country="ag ", geo=()), True),  # published in Argentina
        (record(pub_country="nyu", geo=("s-cl---",)), True),  # about Chile (043)
        (record(pub_country="nyu", geo=(), subjects=("Mexican literature",)), True),  # words
        (unrelated(), False),
    ],
)
def test_keeps_records_about_or_published_in_latin_america(rec, kept):
    assert CONFIG.is_relevant(rec) is kept


def test_parse_parts():
    assert parse_parts("1-3,7", 43) == [1, 2, 3, 7]
    assert parse_parts("5", 43) == [5]
    with pytest.raises(ValueError):
        parse_parts("40-44", 43)


def fake_part(tmp_path: Path, records) -> Path:
    path = tmp_path / "part.utf8.gz"
    with gzip.open(path, "wb") as out:
        out.write(b"".join(encode_record(r) for r in records))
    return path


def test_lands_filtered_pages_and_a_marker(tmp_path):
    records = [record(lccn=f"   500{i:05d} ") for i in range(5)] + [unrelated()]
    part_file = fake_part(tmp_path, records)
    config = MdsSourceConfig(**{**CONFIG.__dict__, "page_size": 2})
    storage = LocalStorage(tmp_path / "landing")

    reports = load_parts(config, [3], tmp_path, storage, fetch=lambda url, target: part_file)

    folder = tmp_path / "landing" / "batch=mds-2016" / "part=03"
    assert sorted(p.name for p in folder.iterdir()) == [
        "_SUCCESS",
        "page-000001.xml",
        "page-000003.xml",
        "page-000005.xml",
    ]
    assert (reports[0].records, reports[0].kept, reports[0].pages) == (6, 5, 3)
    assert json.loads((folder / "_SUCCESS").read_text())["kept"] == 5


def test_landed_parts_are_skipped(tmp_path):
    storage = LocalStorage(tmp_path)
    storage.write("batch=mds-2016/part=01/_SUCCESS", b"{}")

    def fetch(url, target):
        raise AssertionError("must not download a landed part")

    reports = load_parts(CONFIG, [1], tmp_path, storage, fetch=fetch)

    assert reports[0].skipped


def test_download_rejects_a_truncated_file(tmp_path):
    good = fake_part(tmp_path, [record()])
    cut = tmp_path / "cut.gz"
    cut.write_bytes(good.read_bytes()[:-20])  # server closed early, length unknown

    with pytest.raises(ConnectionError):
        download(cut.as_uri(), tmp_path / "out" / "cut.gz", sleep=lambda _: None)
    assert not (tmp_path / "out" / "cut.gz").exists()


def test_download_keeps_a_valid_file(tmp_path):
    good = fake_part(tmp_path, [record()])

    target = download(good.as_uri(), tmp_path / "out" / "good.gz", sleep=lambda _: None)

    assert target.read_bytes() == good.read_bytes()
