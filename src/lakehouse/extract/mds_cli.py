"""Command line entry point: lakehouse-mds (ADR-017).

Examples:
    # One part into a local folder, to look at the pages
    uv run lakehouse-mds --parts 1 --local-dir /tmp/landing

    # Every part into the dev Volume, from the laptop (resumable: run again to continue)
    uv run lakehouse-mds --parts 1-43 --catalog dev --profile <profile>

Downloads are cached in --cache-dir (default .local/mds), ~70 MB per part.
"""

import argparse
import os
import sys
from pathlib import Path

from lakehouse.extract.mds import MdsSourceConfig, PartReport, load_parts
from lakehouse.extract.storage import LandingStorage, LocalStorage, VolumeStorage

DEFAULT_SOURCE = Path("sources/loc_mds.yml")


def parse_parts(spec: str, maximum: int) -> list[int]:
    """ "1-43", "5" or "1,3,7-9" -> sorted part numbers, each between 1 and `maximum`."""
    parts: set[int] = set()
    for chunk in spec.split(","):
        first, _, last = chunk.strip().partition("-")
        parts.update(range(int(first), int(last or first) + 1))
    if not parts or min(parts) < 1 or max(parts) > maximum:
        raise ValueError(f"parts must be between 1 and {maximum}: {spec!r}")
    return sorted(parts)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Land the Latin American records of the MDSConnect snapshot.",
        epilog=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--parts", required=True, help='e.g. "1-43", "1" or "1,5-7"')
    parser.add_argument("--cache-dir", type=Path, default=Path(".local/mds"))
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--catalog", help="environment catalog: dev, qa or prod")
    target.add_argument("--local-dir", type=Path, help="write to a local folder instead")
    parser.add_argument("--profile", help="Databricks CLI profile (with --catalog)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    sys.stdout.reconfigure(line_buffering=True)
    args = parse_args(argv)
    config = MdsSourceConfig.load(args.source)
    parts = parse_parts(args.parts, config.parts)

    storage: LandingStorage
    if args.local_dir:
        storage = LocalStorage(args.local_dir)
    else:
        from databricks.sdk import WorkspaceClient

        storage = VolumeStorage(
            WorkspaceClient(profile=args.profile), config.volume_path(args.catalog)
        )

    print(f"{config.source} batch={config.batch}: {len(parts)} parts")
    reports = load_parts(config, parts, args.cache_dir, storage)
    kept = sum(r.kept for r in reports)
    print(f"done: {kept:,} records landed, {sum(r.skipped for r in reports)} parts skipped")

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as out:
            out.write(step_summary(args.catalog or str(args.local_dir), reports))
    return 0


def step_summary(target: str, reports: list[PartReport]) -> str:
    landed = [r for r in reports if not r.skipped]
    lines = [
        f"### MDSConnect bulk load → {target}",
        "",
        "| Parts landed | Parts skipped | Records read | Records kept |",
        "|---|---|---|---|",
        f"| {len(landed)} | {len(reports) - len(landed)} "
        f"| {sum(r.records for r in landed):,} | {sum(r.kept for r in landed):,} |",
    ]
    return "\n".join(lines) + "\n\n"


if __name__ == "__main__":
    sys.exit(main())
