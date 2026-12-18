#!/usr/bin/env python3
"""Probe the UNC Supercómputo LLM service for deduplication and topic detection.

The service (https://chat.ccad.unc.edu.ar, Open WebUI) serves open models (vLLM) and
embeddings (TEI) to the UNC community through an OpenAI-compatible API, for academic and
scientific use. This script tests whether its embeddings and chat models are useful for:
  1. deduplication: finding records that describe the same work (editions, translations,
     later the same work in another country's catalog);
  2. topic detection: clustering records by meaning and naming each cluster.

Steps (each reads the previous step's output from explore/nlp_out/):
    python3 explore/nlp_probe.py sample --catalog prod --country AR --limit 600
    python3 explore/nlp_probe.py models
    python3 explore/nlp_probe.py embed --model <embedding model id>
    python3 explore/nlp_probe.py dedup --top 40
    python3 explore/nlp_probe.py topics --k 12 --model <chat model id>
    python3 explore/nlp_probe.py project --k 20      # 2-D map + neighbors for the explainer

Credentials: UNC_LLM_API_KEY in the environment (an API key from Open WebUI: Settings,
Account, API keys). Never commit it; .env files are gitignored.
The service shares four GPUs with the whole university, so requests are batched,
throttled and capped.
"""

import argparse
import json
import math
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = os.environ.get("UNC_LLM_BASE_URL", "https://chat.ccad.unc.edu.ar/api")
OUT = Path(__file__).parent / "nlp_out"
THROTTLE_S = 1.0
MAX_REQUESTS = 200
WAREHOUSE_ID = "e6c2754f7de3e336"

_requests = 0


# --- HTTP ------------------------------------------------------------------------------


def api(method: str, path: str, body: dict | None = None, timeout: int = 180) -> dict:
    global _requests
    key = os.environ.get("UNC_LLM_API_KEY")
    if not key:
        sys.exit("Set UNC_LLM_API_KEY (Open WebUI: Settings > Account > API keys).")
    if _requests >= MAX_REQUESTS:
        sys.exit(f"Request cap reached ({MAX_REQUESTS}); raise MAX_REQUESTS on purpose.")
    _requests += 1
    time.sleep(THROTTLE_S)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE_URL + path,
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    for attempt, wait in enumerate((0, 10, 30)):
        time.sleep(wait)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:500]
            if e.code in (429, 502, 503, 504) and attempt < 2:
                print(f"  HTTP {e.code}, retrying", file=sys.stderr)
                continue
            sys.exit(f"HTTP {e.code} on {method} {path}: {detail}")
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < 2:
                print(f"  {e}, retrying", file=sys.stderr)
                continue
            raise
    raise RuntimeError("unreachable")


# --- Steps -----------------------------------------------------------------------------


def cmd_sample(args: argparse.Namespace) -> None:
    """Export a random sample of silver records with the Databricks CLI (profile from env)."""
    sql = f"""
      SELECT record_id, title, author, pub_year, language, lc_class, oclc, isbns,
             concat_ws(' | ', transform(subjects_topical, s -> s.heading)) AS subjects,
             concat_ws(' | ', transform(subjects_geographic, s -> s.heading)) AS places,
             summary
      FROM {args.catalog}.silver.loc_records
      WHERE array_contains(harvest_countries, '{args.country}') AND title IS NOT NULL
      ORDER BY rand({args.seed})
      LIMIT {args.limit}"""
    body = {"warehouse_id": WAREHOUSE_ID, "statement": sql, "wait_timeout": "50s"}
    cmd = ["databricks", "api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body)]
    if args.profile:
        cmd += ["-p", args.profile]
    res = json.loads(subprocess.run(cmd, capture_output=True, text=True, check=True).stdout)
    if res["status"]["state"] != "SUCCEEDED":
        sys.exit(f"Query failed: {res['status']}")
    cols = [c["name"] for c in res["manifest"]["schema"]["columns"]]
    rows = [dict(zip(cols, r)) for r in res["result"].get("data_array", [])]
    OUT.mkdir(exist_ok=True)
    path = OUT / "sample.jsonl"
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"{len(rows)} records -> {path}")


def cmd_models(_: argparse.Namespace) -> None:
    res = api("GET", "/models")
    for m in res.get("data", []):
        print(m.get("id"), "|", m.get("name", ""), "|", m.get("owned_by", ""))


COUNTRY_WORDS = re.compile(
    r"\b(argentin\w*|brasil\w*|brazil\w*|chile\w*|m[eé]xic\w*)\b", re.IGNORECASE
)


def record_text(r: dict, strip_country: bool = False) -> str:
    """What the embedding sees: the fields that say what a work is about.

    With strip_country, places and country names are left out: every record of a country
    sample mentions the country, which then dominates the similarity.
    """
    fields = ["title", "author", "subjects", "summary"] + ([] if strip_country else ["places"])
    text = ". ".join(r[f] for f in fields if r.get(f))
    if strip_country:
        text = COUNTRY_WORDS.sub("", text)
    return text[:2000]


def load_sample() -> list[dict]:
    return [json.loads(line) for line in (OUT / "sample.jsonl").open()]


def cmd_embed(args: argparse.Namespace) -> None:
    rows = load_sample()
    vectors = []
    for i in range(0, len(rows), args.batch):
        batch = rows[i : i + args.batch]
        res = api("POST", "/embeddings", {"model": args.model, "input": [record_text(r, args.strip_country) for r in batch]})
        data = sorted(res["data"], key=lambda d: d["index"])
        vectors += [d["embedding"] for d in data]
        print(f"  {len(vectors)}/{len(rows)}", file=sys.stderr)
    out = {"model": args.model, "ids": [r["record_id"] for r in rows], "vectors": vectors}
    (OUT / "embeddings.json").write_text(json.dumps(out))
    print(f"{len(vectors)} vectors of dim {len(vectors[0])} -> {OUT / 'embeddings.json'}")


def normalize(v: list[float]) -> list[float]:
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / n for x in v]


def load_vectors() -> tuple[list[dict], list[list[float]]]:
    emb = json.loads((OUT / "embeddings.json").read_text())
    by_id = {r["record_id"]: r for r in load_sample()}
    return [by_id[i] for i in emb["ids"]], [normalize(v) for v in emb["vectors"]]


def dot(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


def cmd_dedup(args: argparse.Namespace) -> None:
    """Most similar pairs: candidates for "same work" (editions, translations, duplicates)."""
    rows, vecs = load_vectors()
    pairs = []
    for i in range(len(vecs)):
        for j in range(i + 1, len(vecs)):
            pairs.append((dot(vecs[i], vecs[j]), i, j))
    pairs.sort(reverse=True)
    lines = []
    for sim, i, j in pairs[: args.top]:
        a, b = rows[i], rows[j]
        lines.append(f"{sim:.3f}\n  {a['title']} / {a.get('author')} ({a.get('pub_year')})"
                     f"\n  {b['title']} / {b.get('author')} ({b.get('pub_year')})")
    report = "\n".join(lines)
    (OUT / "dedup_top_pairs.txt").write_text(report + "\n")
    print(report)


def kmeans(vecs: list[list[float]], k: int, seed: int, iters: int = 25) -> list[int]:
    """Spherical k-means (cosine), k-means++ init. Plain Python: fine for a few thousand rows."""
    rnd = random.Random(seed)
    centers = [vecs[rnd.randrange(len(vecs))]]
    while len(centers) < k:
        d = [1 - max(dot(v, c) for c in centers) for v in vecs]
        centers.append(vecs[rnd.choices(range(len(vecs)), weights=[max(x, 0) for x in d])[0]])
    labels = [0] * len(vecs)
    for _ in range(iters):
        new = [max(range(k), key=lambda c: dot(v, centers[c])) for v in vecs]
        if new == labels and _:
            break
        labels = new
        for c in range(k):
            members = [v for v, lab in zip(vecs, labels) if lab == c]
            if members:
                centers[c] = normalize([sum(xs) for xs in zip(*members)])
    return labels


def cmd_topics(args: argparse.Namespace) -> None:
    rows, vecs = load_vectors()
    labels = kmeans(vecs, args.k, args.seed)
    clusters = {}
    for r, lab in zip(rows, labels):
        clusters.setdefault(lab, []).append(r)
    report = []
    for lab, members in sorted(clusters.items(), key=lambda kv: -len(kv[1])):
        titles = "\n".join(f"- {m['title']} [{m.get('subjects') or ''}]" for m in members[:15])
        name = "(no model given)"
        if args.model:
            res = api("POST", "/chat/completions", {
                "model": args.model,
                "temperature": 0,
                "messages": [
                    {"role": "system", "content": "You label clusters of library catalog records. "
                     "Answer with a topic label of at most 6 words, in Spanish, nothing else."},
                    {"role": "user", "content": f"Records in the cluster:\n{titles}"},
                ],
            })
            name = res["choices"][0]["message"]["content"].strip()
        report.append(f"## {name}  ({len(members)} records)\n{titles}\n")
    text = "\n".join(report)
    (OUT / f"topics_k{args.k}.md").write_text(text)
    print(text)


def pca(vecs: list[list[float]], dims: int, iters: int = 30, seed: int = 42) -> list[list[float]]:
    """Top principal components by power iteration with deflation (no numpy)."""
    n, d = len(vecs), len(vecs[0])
    mean = [sum(v[j] for v in vecs) / n for j in range(d)]
    x = [[v[j] - mean[j] for j in range(d)] for v in vecs]
    rnd = random.Random(seed)
    comps = []
    for _ in range(dims):
        w = normalize([rnd.gauss(0, 1) for _ in range(d)])
        for _ in range(iters):
            proj = [dot(row, w) for row in x]
            w = [sum(proj[i] * x[i][j] for i in range(n)) for j in range(d)]
            for c in comps:  # deflation: stay orthogonal to earlier components
                k = dot(w, c)
                w = [a - k * b for a, b in zip(w, c)]
            w = normalize(w)
        comps.append(w)
    return [[dot(row, c) for c in comps] for row in x]


def tsne(x: list[list[float]], perplexity: float = 30, iters: int = 500, seed: int = 42) -> list[list[float]]:
    """Exact t-SNE (van der Maaten 2008) in plain Python: fine for ~1,000 points."""
    n = len(x)
    d2 = [[sum((a - b) ** 2 for a, b in zip(x[i], x[j])) for j in range(n)] for i in range(n)]
    p = [[0.0] * n for _ in range(n)]
    target = math.log(perplexity)
    for i in range(n):  # binary search of each point's bandwidth to match the perplexity
        lo, hi, beta = 0.0, math.inf, 1.0
        for _ in range(50):
            row = [0.0 if j == i else math.exp(-d2[i][j] * beta) for j in range(n)]
            z = sum(row) or 1e-12
            h = math.log(z) + beta * sum(d2[i][j] * row[j] for j in range(n)) / z
            if abs(h - target) < 1e-5:
                break
            if h > target:
                lo, beta = beta, beta * 2 if hi == math.inf else (beta + hi) / 2
            else:
                hi, beta = beta, (beta + lo) / 2
        for j in range(n):
            p[i][j] = row[j] / z
    pij = [[(p[i][j] + p[j][i]) / (2 * n) for j in range(n)] for i in range(n)]
    rnd = random.Random(seed)
    y = [[rnd.gauss(0, 1e-4), rnd.gauss(0, 1e-4)] for _ in range(n)]
    vel = [[0.0, 0.0] for _ in range(n)]
    for it in range(iters):
        exag = 12.0 if it < 100 else 1.0
        mom = 0.5 if it < 250 else 0.8
        num = [[0.0 if i == j else 1 / (1 + (y[i][0] - y[j][0]) ** 2 + (y[i][1] - y[j][1]) ** 2)
                for j in range(n)] for i in range(n)]
        zq = sum(map(sum, num))
        for i in range(n):
            gx = gy = 0.0
            yi, ni, pi = y[i], num[i], pij[i]
            for j in range(n):
                m = (exag * pi[j] - ni[j] / zq) * ni[j]
                gx += m * (yi[0] - y[j][0])
                gy += m * (yi[1] - y[j][1])
            vel[i][0] = mom * vel[i][0] - 200 * 4 * gx
            vel[i][1] = mom * vel[i][1] - 200 * 4 * gy
        for i in range(n):
            y[i][0] += vel[i][0]
            y[i][1] += vel[i][1]
        if it % 100 == 0:
            print(f"  t-SNE iteration {it}/{iters}", file=sys.stderr)
    return y


def cmd_project(args: argparse.Namespace) -> None:
    """2-D map of the embeddings, clusters and nearest neighbors, for the visual explainer."""
    rows, vecs = load_vectors()
    labels = kmeans(vecs, args.k, args.seed)
    names = {}
    md = OUT / f"topics_k{args.k}.md"
    if md.exists():  # map cluster ids to the names the chat model gave, by first listed title
        first_title = {}
        for block in md.read_text().split("## ")[1:]:
            head, *lines = block.splitlines()
            first_title[lines[0][2:].rsplit(" [", 1)[0]] = head.rsplit("  (", 1)[0]
        for r, lab in zip(rows, labels):
            if lab not in names and r["title"] in first_title:
                names[lab] = first_title[r["title"]]
    print("PCA to 50 dims...", file=sys.stderr)
    reduced = pca(vecs, 50)
    xy = tsne(reduced, iters=args.iters)
    pca2 = [r[:2] for r in reduced]
    print("nearest neighbors...", file=sys.stderr)
    points = []
    for i, r in enumerate(rows):
        sims = sorted(((dot(vecs[i], vecs[j]), j) for j in range(len(vecs)) if j != i), reverse=True)
        points.append({
            "id": r["record_id"], "title": r["title"], "author": r.get("author"),
            "year": r.get("pub_year"), "subjects": r.get("subjects"), "text": record_text(r, True),
            "cluster": labels[i], "x": round(xy[i][0], 3), "y": round(xy[i][1], 3),
            "px": round(pca2[i][0], 4), "py": round(pca2[i][1], 4),
            "nn": [[j, round(s, 3)] for s, j in sims[:8]],
            "v16": [round(v, 3) for v in vecs[i][:16]],
        })
    sims_all = [dot(vecs[i], vecs[j]) for i in range(len(vecs)) for j in range(i + 1, len(vecs))]
    hist = [0] * 20
    for s in sims_all:
        hist[min(19, max(0, int((s + 0) * 20)))] += 1
    out = {"model": json.loads((OUT / "embeddings.json").read_text())["model"], "dim": len(vecs[0]),
           "k": args.k, "clusters": {str(c): names.get(c, f"Cluster {c}") for c in sorted(set(labels))},
           "similarity_histogram": hist, "points": points}
    (OUT / "projection.json").write_text(json.dumps(out, ensure_ascii=False))
    print(f"{len(points)} points -> {OUT / 'projection.json'}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sample")
    s.add_argument("--catalog", default="prod")
    s.add_argument("--country", default="AR")
    s.add_argument("--limit", type=int, default=600)
    s.add_argument("--seed", type=int, default=42)
    s.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE"))
    sub.add_parser("models")
    e = sub.add_parser("embed")
    e.add_argument("--model", required=True)
    e.add_argument("--batch", type=int, default=32)
    e.add_argument("--strip-country", action="store_true", help="leave out places and country names")
    d = sub.add_parser("dedup")
    d.add_argument("--top", type=int, default=40)
    t = sub.add_parser("topics")
    t.add_argument("--k", type=int, default=12)
    t.add_argument("--seed", type=int, default=42)
    t.add_argument("--model", help="chat model id to name clusters; omit to only cluster")
    pr = sub.add_parser("project")
    pr.add_argument("--k", type=int, default=20)
    pr.add_argument("--seed", type=int, default=42)
    pr.add_argument("--iters", type=int, default=500)
    args = p.parse_args()
    {"sample": cmd_sample, "models": cmd_models, "embed": cmd_embed,
     "dedup": cmd_dedup, "topics": cmd_topics, "project": cmd_project}[args.cmd](args)


if __name__ == "__main__":
    main()
