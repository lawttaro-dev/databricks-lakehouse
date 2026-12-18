#!/usr/bin/env python3
"""Explore the Library of Congress MDSConnect bulk files (Books All 2016).

MDSConnect is LoC's free bulk distribution of MARC records ("Books All": ~25M records,
43 gzipped parts of ~70 MB, binary MARC 21 in UTF-8, also MARCXML). This script downloads
one part and measures how much of it is about, or published in, Latin America, to size a
bulk load before designing it.

Latin America is detected three ways, matching the "country" question of docs/02:
  - about (geo):   043 $a geographic area codes (s- South America, n-mx Mexico,
                   nc Central America, nw West Indies)
  - about (words): 650/651 headings naming a country, like the SRU subject query
  - published in:  008/15-17 MARC country of publication

Usage:
    python3 explore/mds_explore.py scan --parts 1-43     # resumable; raw files kept in mds_raw/
    python3 explore/mds_explore.py overlap --profile <databricks profile>
"""

import argparse
import collections
import gzip
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE = "https://www.loc.gov/cds/downloads/MDSConnect/BooksAll.2016.part{:02d}.utf8.gz"
RAW = Path(__file__).parent / "mds_raw"
OUT = Path(__file__).parent / "mds_out"
WAREHOUSE_ID = "e6c2754f7de3e336"
MAX_DOWNLOAD_S = 600  # a 70 MB part normally takes under a minute

LATAM_PUB = {
    "ag": "AR", "bl": "BR", "cl": "CL", "mx": "MX", "ck": "CO", "pe": "PE", "ve": "VE",
    "uy": "UY", "py": "PY", "bo": "BO", "ec": "EC", "cu": "CU", "dr": "DO", "gt": "GT",
    "ho": "HN", "es": "SV", "nq": "NI", "cr": "CR", "pn": "PA", "pr": "PR", "ht": "HT",
}
LATAM_GEO_PREFIXES = ("s-", "n-mx", "nc", "nw")
COUNTRY_WORDS = {
    "AR": ("Argentin",), "BR": ("Brazil",), "CL": ("Chile",), "MX": ("Mexic",),
    "CO": ("Colombia",), "PE": ("Peru",), "VE": ("Venezuela",), "UY": ("Uruguay",),
    "CU": ("Cuba",), "BO": ("Bolivia",), "EC": ("Ecuador",), "PY": ("Paraguay",),
}


def download(part: int) -> Path:
    """Download one part once. Retries transient errors (loc.gov sits behind Cloudflare and
    answers 520/5xx now and then) and writes to a temp name, so a cut download never counts."""
    RAW.mkdir(exist_ok=True)
    path = RAW / f"BooksAll.2016.part{part:02d}.utf8.gz"
    if path.exists():
        return path
    url = BASE.format(part)
    tmp = path.with_suffix(".tmp")
    for attempt, wait in enumerate((0, 30, 60, 120, 300)):
        time.sleep(wait or 5)  # be polite between files, back off on errors
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (research script)"})
            print(f"downloading {url}", file=sys.stderr)
            with urllib.request.urlopen(req, timeout=300) as resp, tmp.open("wb") as f:
                expected = int(resp.headers.get("Content-Length") or 0)
                started = time.monotonic()
                while chunk := resp.read(1 << 20):
                    f.write(chunk)
                    if time.monotonic() - started > MAX_DOWNLOAD_S:  # a trickling stall never times out
                        raise ConnectionError(f"download slower than {MAX_DOWNLOAD_S} s, retrying")
            got = tmp.stat().st_size
            if expected and got != expected:  # the server sometimes closes early without an error
                raise ConnectionError(f"short download: {got:,} of {expected:,} bytes")
            with gzip.open(tmp, "rb") as g:  # integrity: read to the end
                while g.read(1 << 24):
                    pass
            tmp.rename(path)
            return path
        except (urllib.error.URLError, TimeoutError, ConnectionError, EOFError, OSError) as e:
            print(f"  attempt {attempt + 1} failed: {e}", file=sys.stderr)
    sys.exit(f"Could not download part {part}; rerun to resume")


def records(path: Path):
    """Yield {tag: [field, ...]} from ISO 2709 binary MARC (no pymarc needed).

    Control fields (00X) are strings; data fields are lists of (code, value) subfields.
    """
    with gzip.open(path, "rb") as f:
        while head := f.read(5):
            if not head.strip():
                break
            length = int(head)
            rec = head + f.read(length - 5)
            base = int(rec[12:17])
            directory = rec[24 : base - 1]
            fields = collections.defaultdict(list)
            for i in range(0, len(directory), 12):
                tag = directory[i : i + 3].decode()
                flen = int(directory[i + 3 : i + 7])
                start = int(directory[i + 7 : i + 12])
                raw = rec[base + start : base + start + flen - 1].decode("utf-8", "replace")
                if tag < "010":
                    fields[tag].append(raw)
                else:
                    subs = [(s[0], s[1:]) for s in raw[2:].split("\x1f") if s]
                    fields[tag].append(subs)
            yield fields


def lccn(rec: dict) -> str | None:
    """Normalized LCCN from 010 $a ("   00002972 " -> "00002972"), as silver stores it."""
    for fld in rec["010"]:
        for code, value in fld:
            if code == "a" and value.strip():
                return value.split("/")[0].replace(" ", "").replace("-", "").lower()
    return None


def analyze(part: int) -> dict:
    out_path = OUT / f"part{part:02d}_summary.json"
    if out_path.exists():  # resumable: parts already analyzed are skipped
        return json.loads(out_path.read_text())
    path = download(part)
    total = 0
    years, latam_decades = collections.Counter(), collections.Counter()
    pub, about_country = collections.Counter(), collections.Counter()
    geo_latam = words_latam = any_latam = 0
    lccns, samples = [], []
    for rec in records(path):
        total += 1
        f008 = rec["008"][0] if rec["008"] else ""
        year = f008[7:11]
        decade = year[:3] + "0s" if year.isdigit() else "unknown"
        years[decade] += 1
        pub_code = f008[15:18].strip()
        is_pub = pub_code in LATAM_PUB
        if is_pub:
            pub[LATAM_PUB[pub_code]] += 1
        geos = [v for fld in rec["043"] for c, v in fld if c == "a"]
        is_geo = any(g.startswith(LATAM_GEO_PREFIXES) for g in geos)
        headings = " ".join(v for t in ("650", "651") for fld in rec[t] for c, v in fld if c in "az")
        hit = {cc for cc, words in COUNTRY_WORDS.items() if any(w in headings for w in words)}
        about_country.update(hit)
        geo_latam += is_geo
        words_latam += bool(hit)
        if is_geo or hit or is_pub:
            any_latam += 1
            latam_decades[decade] += 1
            n = lccn(rec)
            if n:
                lccns.append(n)
            if len(samples) < 20:
                title = " ".join(v for fld in rec["245"] for c, v in fld if c in "ab")
                samples.append({"001": rec["001"][0] if rec["001"] else None, "year": year,
                                "pub": pub_code, "geo": geos, "title": title})
    summary = {
        "part": part, "file_mb": round(path.stat().st_size / 1e6, 1), "records": total,
        "latam_any": any_latam, "latam_about_geo_043": geo_latam,
        "latam_about_subject_words": words_latam, "latam_published_008": sum(pub.values()),
        "published_by_country": dict(pub.most_common()),
        "about_by_country_words": dict(about_country.most_common()),
        "decades": dict(sorted(years.items())), "latam_decades": dict(sorted(latam_decades.items())),
        "samples": samples,
    }
    OUT.mkdir(exist_ok=True)
    (OUT / f"part{part:02d}_latam_lccns.txt").write_text("\n".join(lccns) + "\n")
    out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    return summary


def cmd_scan(args: argparse.Namespace) -> None:
    first, _, last = args.parts.partition("-")
    parts = range(int(first), int(last or first) + 1)
    total = collections.Counter()
    by_pub, by_about, decades = collections.Counter(), collections.Counter(), collections.Counter()
    for part in parts:
        s = analyze(part)
        print(f"part {part:02d}: {s['records']:,} records, {s['latam_any']:,} Latin America", file=sys.stderr)
        for k in ("records", "latam_any", "latam_about_geo_043", "latam_about_subject_words", "latam_published_008"):
            total[k] += s[k]
        by_pub.update(s["published_by_country"])
        by_about.update(s["about_by_country_words"])
        decades.update(s.get("latam_decades", {}))
    result = {"parts": f"{parts.start}-{parts.stop - 1}", **total,
              "published_by_country": dict(by_pub.most_common()),
              "about_by_country_words": dict(by_about.most_common()),
              "latam_decades": dict(sorted(decades.items()))}
    (OUT / "scan_total.json").write_text(json.dumps(result, ensure_ascii=False, indent=1))
    print(json.dumps(result, ensure_ascii=False, indent=1))


def silver_lccns(catalog: str, profile: str | None) -> set[str]:
    """All LCCNs in <catalog>.silver.loc_records, through the SQL Statement API (paged)."""
    body = {"warehouse_id": WAREHOUSE_ID, "wait_timeout": "50s",
            "statement": f"SELECT DISTINCT lower(lccn) FROM {catalog}.silver.loc_records WHERE lccn IS NOT NULL"}

    def cli(*cmd: str) -> dict:
        full = ["databricks", "api", *cmd] + (["-p", profile] if profile else [])
        return json.loads(subprocess.run(full, capture_output=True, text=True, check=True).stdout)

    res = cli("post", "/api/2.0/sql/statements", "--json", json.dumps(body))
    if res["status"]["state"] != "SUCCEEDED":
        sys.exit(f"Query failed: {res['status']}")
    out = {r[0] for r in res["result"].get("data_array", [])}
    nxt = res["result"].get("next_chunk_internal_link")
    while nxt:
        chunk = cli("get", nxt)
        out |= {r[0] for r in chunk.get("data_array", [])}
        nxt = chunk.get("next_chunk_internal_link")
    return out


def cmd_overlap(args: argparse.Namespace) -> None:
    mds = set()
    for f in sorted(OUT.glob("part*_latam_lccns.txt")):
        mds |= {line for line in f.read_text().split() if line}
    silver = silver_lccns(args.catalog, args.profile)
    both = mds & silver
    result = {"mds_latam_lccns": len(mds), "silver_lccns": len(silver), "in_both": len(both),
              "only_mds": len(mds - silver), "only_silver": len(silver - mds),
              "share_of_silver_found_in_mds": round(len(both) / max(1, len(silver)), 3)}
    (OUT / "overlap.json").write_text(json.dumps(result, indent=1))
    print(json.dumps(result, indent=1))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("scan", help="download and analyze parts, e.g. --parts 1-43")
    s.add_argument("--parts", default="1")
    o = sub.add_parser("overlap", help="compare Latin American LCCNs with silver")
    o.add_argument("--catalog", default="prod")
    o.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE"))
    args = p.parse_args()
    {"scan": cmd_scan, "overlap": cmd_overlap}[args.cmd](args)


if __name__ == "__main__":
    main()
