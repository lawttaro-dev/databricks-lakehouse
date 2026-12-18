"""Bulk load of the LoC MDSConnect snapshot into landing storage (ADR-017).

Each part is downloaded once (kept in a local cache folder), its Latin American records are
filtered and written as MARCXML pages the bronze reader already understands:

    <volume>/batch=<batch>/part=<NN>/page-<NNNNNN>.xml
    <volume>/batch=<batch>/part=<NN>/_SUCCESS

As in the SRU harvest, a part is complete only when its _SUCCESS marker exists, so a run can
stop anywhere and resume.
"""

import gzip
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import yaml

from lakehouse.extract.marc21 import MarcRecord, read_records, to_marcxml
from lakehouse.extract.storage import LandingStorage

USER_AGENT = "lakehouse-mds (bibliographic research)"
RETRY_WAITS = (30, 60, 120, 300)
MAX_DOWNLOAD_SECONDS = 600  # a ~70 MB part takes under a minute; a stall never times out


@dataclass(frozen=True)
class MdsSourceConfig:
    source: str
    url_template: str
    parts: int
    batch: str
    volume: str
    page_size: int
    published_in: frozenset[str]
    geo_prefixes: tuple[str, ...]
    subject_words: tuple[str, ...]

    @classmethod
    def load(cls, path: Path) -> "MdsSourceConfig":
        raw = yaml.safe_load(path.read_text())
        if raw.get("protocol") != "mds":
            raise ValueError(f"{path}: expected protocol 'mds', got {raw.get('protocol')!r}")
        rules = raw["filter"]
        return cls(
            source=raw["source"],
            url_template=raw["url_template"],
            parts=int(raw["parts"]),
            batch=raw["batch"],
            volume=raw["volume"],
            page_size=int(raw["page_size"]),
            published_in=frozenset(rules["published_in"]),
            geo_prefixes=tuple(rules["geo_prefixes"]),
            subject_words=tuple(rules["subject_words"]),
        )

    def volume_path(self, catalog: str) -> str:
        schema, volume = self.volume.split(".")
        return f"/Volumes/{catalog}/{schema}/{volume}"

    def is_relevant(self, record: MarcRecord) -> bool:
        """About or published in Latin America, by any of the three rules."""
        f008 = record.control("008") or ""
        if f008[15:18].strip() in self.published_in:
            return True
        if any(
            g.startswith(self.geo_prefixes) for f in record.fields("043") for g in f.values("a")
        ):
            return True
        headings = " ".join(v for f in record.fields("650", "651") for v in f.values("a", "z"))
        return any(word in headings for word in self.subject_words)


@dataclass
class PartReport:
    part: int
    records: int = 0
    kept: int = 0
    pages: int = 0
    skipped: bool = False


def download(url: str, target: Path, sleep: Callable[[float], None] = time.sleep) -> Path:
    """Download once into `target`, validated: the server sometimes closes early without an
    error (checked against Content-Length and by reading the gzip to the end) or stalls."""
    if target.exists():
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".tmp")
    errors = []
    for wait in (0, *RETRY_WAITS):
        sleep(wait)
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=120) as response, tmp.open("wb") as out:
                expected = int(response.headers.get("Content-Length") or 0)
                started = time.monotonic()
                while chunk := response.read(1 << 20):
                    out.write(chunk)
                    if time.monotonic() - started > MAX_DOWNLOAD_SECONDS:
                        raise ConnectionError(f"slower than {MAX_DOWNLOAD_SECONDS} s")
            if expected and tmp.stat().st_size != expected:
                raise ConnectionError(f"short download: {tmp.stat().st_size} of {expected} bytes")
            with gzip.open(tmp, "rb") as check:
                while check.read(1 << 24):
                    pass
            tmp.rename(target)
            return target
        except (urllib.error.URLError, TimeoutError, ConnectionError, EOFError, OSError) as e:
            errors.append(str(e))
    raise ConnectionError(f"{url}: gave up after {len(errors)} attempts: {errors[-1]}")


def pages(records: Iterator[MarcRecord], size: int) -> Iterator[list[MarcRecord]]:
    page: list[MarcRecord] = []
    for record in records:
        page.append(record)
        if len(page) == size:
            yield page
            page = []
    if page:
        yield page


def land_part(
    config: MdsSourceConfig, part: int, gz_path: Path, storage: LandingStorage
) -> PartReport:
    """Filter one downloaded part and write its pages and _SUCCESS marker."""
    prefix = f"batch={config.batch}/part={part:02d}"
    report = PartReport(part)

    def relevant() -> Iterator[MarcRecord]:
        with gzip.open(gz_path, "rb") as stream:
            for record in read_records(stream):
                report.records += 1
                if config.is_relevant(record):
                    report.kept += 1
                    yield record

    first = 1
    for page in pages(relevant(), config.page_size):
        storage.write(f"{prefix}/page-{first:06d}.xml", to_marcxml(page))
        first += len(page)
        report.pages += 1
    marker = {
        "part": part,
        "records": report.records,
        "kept": report.kept,
        "landed_at": datetime.now(UTC).isoformat(),
    }
    storage.write(f"{prefix}/_SUCCESS", json.dumps(marker).encode())
    return report


def load_parts(
    config: MdsSourceConfig,
    parts: list[int],
    cache: Path,
    storage: LandingStorage,
    fetch: Callable[[str, Path], Path] = download,
    log: Callable[[str], None] = print,
) -> list[PartReport]:
    reports = []
    for part in parts:
        if storage.exists(f"batch={config.batch}/part={part:02d}/_SUCCESS"):
            reports.append(PartReport(part, skipped=True))
            log(f"part {part:02d}: already landed, skipped")
            continue
        url = config.url_template.format(part=part)
        gz_path = fetch(url, cache / Path(url).name)
        report = land_part(config, part, gz_path, storage)
        reports.append(report)
        log(f"part {part:02d}: kept {report.kept:,} of {report.records:,} in {report.pages} pages")
    return reports
