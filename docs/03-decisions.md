# Architecture decisions

Short log of decisions taken, newest last. Each entry: context, decision, consequences.

## ADR-001 — Databricks Free Edition, one catalog per environment

- **Context:** zero budget. Free Edition allows one workspace, serverless compute only, 5 concurrent job tasks, one active declarative pipeline per type, restricted outbound internet, non-commercial use.
- **Decision:** use Free Edition. Environments `dev`, `qa`, `prod` are Unity Catalog **catalogs** in the single workspace.
- **Consequences:** the design must stay portable to a paid account, where only Asset Bundle targets change (e.g. one workspace per environment).

## ADR-002 — Local development with open-source Spark

- **Context:** Databricks cannot run locally.
- **Decision:** local unit tests use `pyspark` + `delta-spark`. Unity Catalog OSS is deferred.
- **Consequences:** transformations are pure `DataFrame -> DataFrame` functions, and table I/O stays at the edges, parameterized by catalog.

## ADR-003 — CI/CD authenticates with OAuth M2M (service principal)

- **Context:** verified on 2026-11-04 that Free Edition supports service principals and OAuth M2M secrets. A service principal needs the `workspace-access` entitlement.
- **Decision:** GitHub Actions authenticates as a service principal. No personal access tokens.

## ADR-004 — Conventional Commits

- **Decision:** commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `ci`, with a scope).
- **Consequences:** enables automatic changelog and versioning for prod releases.

## ADR-005 — First source: Library of Congress catalog (SRU)

- See [02-data-source-loc-catalog.md](02-data-source-loc-catalog.md).
- **Decision:** the extractor runs outside Databricks (GitHub Actions), lands files in a Volume, and Auto Loader ingests them into bronze.

## ADR-006 — Land raw MARCXML, parse in Spark

- **Context:** landing-zone rule: store what the source returns, untransformed.
- **Decision:** the extractor writes the **raw SRU MARCXML pages** to the Volume. Parsing happens in the bronze Spark job (how: ADR-011, which replaces the original `pymarc` plan).
- **Consequences:** parsing bugs are fixed by reprocessing landed files, without calling LoC again.

## ADR-007 — Pipelines in PySpark on Lakeflow Jobs

- **Context:** Free Edition supports neither Scala nor R and allows only one active declarative pipeline per type, so dev/qa/prod pipelines could not run at the same time.
- **Decision:** transformations are written in PySpark (with `spark.sql` where SQL reads better) and orchestrated with Lakeflow Jobs defined in the Asset Bundle.
- **Consequences:** same language as the extractor and the future NLP stages, unit-testable with pytest. Declarative pipelines may be tried later for comparison.

## ADR-008 — Full-history backfill plus variable rolling window

- **Context:** SRU has no "changed since" query, and LoC catalogs recent years late.
- **Decision:** one extractor with two modes:
  - `backfill`: the whole history, split into `(country, year)` partitions, resumable over several days with a request budget per run.
  - `window`: re-harvests the last N publication years daily. N is a parameter (`--window-years`), with a default in the source config.
- **Consequences:** a partition counts as done only when its success marker exists in the Volume, so any run can be stopped and resumed. Older corrections are picked up by re-running `backfill` periodically.

## ADR-009 — Connectors: protocol client + source config

- **Decision:** one reusable client per protocol (SRU first), and one YAML config per source (endpoint, query template, countries and terms, window default, throttle). Parsers per format (MARCXML) live in the bronze job (see ADR-006).
- **Consequences:** a new library that speaks SRU is a new YAML, not new code.

## ADR-010 — Unity Catalog objects managed outside the bundle

- **Context:** Asset Bundles can manage schemas and volumes, but a resource removed from the bundle is deleted on the next deploy, and deleting a schema drops its tables. In `mode: development` the bundle also prefixes schema names per user (`dev_<user>_bronze`).
- **Decision:** catalogs, schemas and volumes are created by an idempotent SQL template (`infra/unity_catalog.sql`) applied with `infra/apply_unity_catalog.py`. The bundle only manages jobs and code.
- **Consequences:** long-lived data containers cannot be dropped by a bundle change. Layout per catalog: schemas `landing` (Volumes with raw files), `bronze`, `silver`, `gold`. One Volume per source (`landing.loc_sru`).

## ADR-011 — Parse MARCXML with Spark's built-in XML source

- **Context:** ADR-006 planned a Python UDF with `pymarc` producing MARC-in-JSON. Spark 4 and Databricks ship a native XML data source, also supported by Auto Loader (`cloudFiles.format = "xml"`).
- **Decision:** bronze reads pages with `format("xml")`, `rowTag = "record"` and an explicit schema (`leader`, `controlfield[]`, `datafield[]` with `subfield[]`). Bronze stores these typed arrays, not a JSON string. Auto Loader checkpoints live in the Volume `<catalog>.bronze.checkpoints`.
- **Alternatives:** `pymarc` in a UDF: familiar Python and full MARC support, but every row crosses the JVM/Python boundary, it adds a dependency to the serverless environment, and silver would have to parse JSON again.
- **Consequences:** no Python per row and no extra dependency. The schema must be explicit, because inference turns tags into numbers and breaks on blank indicators. Silver works with array functions (`filter`, `transform`, `explode`). `pymarc` stays an option for edge cases (for example MARC-8 encoded records).

## ADR-012 — Silver: latest version per record, MERGE with country union

- **Context:** bronze holds every record as landed: the same `001` appears again after re-harvests, inside overlapping or repeated pages, and once per country query that matched it.
- **Decision:**
  - The silver job streams only the rows appended to bronze since its last run (Delta table as a streaming source, `availableNow`) and applies each micro-batch with `foreachBatch` + Delta `MERGE` on `record_id`.
  - Within a batch, keep the version with the newest `005` and collect every country that matched (`harvest_countries`).
  - In the MERGE: a newer `005` replaces every column; an older or equal one only adds new countries; anything else is a no-op, so reprocessing is safe.
  - Three notions of "country" are kept apart: `harvest_countries` (subject query), `pub_country` (`008/15-17`) and `geo_areas` (`043`). Gold decides which to use (doc 02, open decision 1).
  - Subjects (`650`, `651`) are arrays of structs `{heading, topics, places, periods, forms, vocabulary}`, keeping LCSH apart from other vocabularies such as BISAC.
- **Alternatives:** rebuilding silver from the whole of bronze on every run: simpler and always consistent, but its cost grows with history (~500k records expected). Can be used as a periodic repair.
- **Consequences:** silver is updated incrementally and idempotently. A record deleted at the source stays in silver (SRU cannot report deletions).

## ADR-013 — CI/CD with GitHub Actions, one service principal per environment

- **Context:** qa and prod must only change through reviewed, tested code, deployed by a non-human identity. Free GitHub accounts offer branch protection and deployment approvals only on public repositories.
- **Decision:**
  - The repository is **public**. `main` is protected: changes arrive through pull requests with green checks (`test`, `validate`).
  - Pull request: `ruff`, `pytest` (local Spark + Delta on the runner) and `bundle validate -t qa`.
  - Merge to `main`: deploy to **qa** automatically (deploy only; running the job waits for scheduled extraction).
  - Tag `vX.Y.Z` on a commit of `main`: tests again, manual approval in the GitHub `prod` environment, deploy to **prod**.
  - **One service principal per environment** (`sp-lakehouse-qa`, `sp-lakehouse-prod`), each with privileges on its own catalog only (`infra/grants.sql`), authenticated with OAuth M2M secrets stored as GitHub environment secrets.
  - Workspace users (`account users`) get read-only access to qa and prod (added 2026-11-16): production is inspected, never edited by hand.
- **Alternatives:** a private repository (no enforced protection on the free plan); one shared principal (a qa mistake could write prod); a manual "deploy to prod" button instead of tags (no release history).
- **Consequences:** jobs in qa/prod run as their principal and the principal owns the tables it creates. Releases are git tags, so a changelog can be generated from Conventional Commits between tags. Development moves to branches and pull requests.

## ADR-014 — Scheduled extraction in GitHub Actions, separate environment for data operations

- **Context:** the extractor cannot run inside Databricks (ADR-005). qa and prod need data on a schedule, and prod needs the full history. The GitHub `prod` environment requires approval and accepts only tags, which suits code releases but would block a daily run.
- **Decision:**
  - A daily workflow (`.github/workflows/extract.yml`, 06:00 UTC, also manual) extracts and then runs `loc-sru` (bronze → silver) in the same environment.
  - **qa:** smoke scope (window of 1 year, one country), enough to prove the pipeline runs as `sp-lakehouse-qa`.
  - **prod:** rolling window (default years from the source config) plus a backfill 1990–2026 with a 1,500-request budget, which resumes every day until complete and then costs no requests.
  - qa and prod run one after the other (never in parallel against LoC).
  - Data operations in prod use the GitHub environment **`prod-data`**: same service principal, its own OAuth secret, deployments only from `main`, no approval. Code still reaches prod only through `release` and the approved `prod` environment.
- **Alternatives:** full scope in qa too (twice the load on LoC); copying dev's landing into prod (mixes environments); a Databricks schedule for the job (could run before the extraction ends).
- **Consequences:** prod silver is at most one day old. The backfill end year is fixed in the workflow and must be bumped each January. GitHub disables scheduled workflows after 60 days without repository activity.

## ADR-015 — Keep Free Edition, and keep it alive with a human login

**Superseded by ADR-016 (2026-12-17).**

- **Context:** Free Edition refuses new job runs (`FEATURE_DISABLED`) once no human has used the workspace for about 4-6 days, and accepts them again shortly after the owner logs in (see the 2026-12-17 entry in `06-lessons-learned.md`). Scheduled runs come from a service principal, so they never count as activity.
- **Decision:**
  - Stay on Free Edition. The owner logs in to the workspace at least every 3 days.
  - The extract workflow runs jobs through `.github/scripts/run-job.sh`: a refused run is a warning while the job last succeeded less than 2 days ago, and a failure after that, with "log in to the workspace" as the action.
- **Alternatives:** a paid workspace (no block, a few USD a day at our ~1 DBU/day, needs an account migration); running CI with the owner's personal credentials to look like human activity (works around a platform control, risks the account, puts personal credentials in GitHub: rejected); a Databricks-native schedule (the block is organization-wide, so it would most likely be refused too).
- **Consequences:** the pipeline depends on the owner's routine; an absence of more than ~4 days pauses bronze/silver, while extraction keeps landing files that the first run afterwards ingests. Revisit if the project gets real users.

## ADR-016 — The Free Edition run block is a limit of the lab, not something to work around

- **Context:** ADR-015 made the owner part of the pipeline (log in every 3 days, an email when runs are blocked). That contradicts the project's goal: an architecture that runs unattended and moves to a paid account by changing bundle targets only. Free Edition was a budget constraint, never part of the design. prod has no consumers yet, so a few days of stale silver cost nothing.
- **Decision:**
  - Accept that on Free Edition bronze/silver are refreshed only while the workspace is in use. Extraction keeps landing files every day; the first accepted run ingests them all, so nothing is lost.
  - A refused run is always a warning in the extract workflow (`.github/scripts/run-job.sh`), never a failure or an email. No login routine, no reminders.
  - Move qa and prod to a paid workspace (serverless pay-as-you-go, dev stays on Free Edition) when gold exists and someone consumes the catalog. That move is also the test of the portability promise.
- **Alternatives:** ADR-015 (the owner as a pipeline component); paying now (freshness nobody uses yet); running CI with the owner's credentials to look like human activity (works around a platform control: rejected).
- **Consequences:** prod silver can lag by days or weeks while nobody uses the workspace; the step summary of each extract run says when a run was refused. "Refreshed daily" holds for extraction, not for bronze/silver, until the paid move.


## ADR-017 — Bulk load of the MDSConnect snapshot, one silver record per LCCN

- **Context:** LoC's MDSConnect "Books All 2016" snapshot holds 639k records about or published in Latin America, 560k of them missing from silver (`02-data-source-loc-catalog.md`, "Bulk snapshot"). It is the same catalog as the SRU endpoint, delivered through another channel, with one difference that matters: its MARC 001 is the LCCN, while SRU's 001 is an internal record id. 80k works arrive through both channels. Free Edition has a fair-use compute quota with no published number.
- **Decision:**
  - **Filter outside Databricks.** A new command, `lakehouse-mds`, downloads the 43 binary MARC parts, keeps the records about or published in Latin America (043 geographic codes, 650/651 country words, 008/15-17 country of publication; lists in `sources/loc_mds.yml`), and lands them. Databricks parses ~640k records instead of 10.5M.
  - **Land MARCXML pages**, 1,000 records each, under the same landing Volume: `landing.loc_sru/batch=mds-2016/part=<NN>/page-<NNNNNN>.xml`, with a `_SUCCESS` marker per part (resumable, like the harvest). The bronze reader and Auto Loader stream stay as they are; `batch` tells the channels apart.
  - **One silver row per work, keyed on the normalized LCCN** (`record_key`; `loc-001:<001>` when a record has no LCCN). Both channels MERGE into the same table; the newest 005 wins, so the daily SRU window updates works first loaded from the 2016 snapshot.
  - **Silver states what "country" means** (open decision 1 of `02-data-source-loc-catalog.md`): `about_countries` from the 043 codes, `pub_country` from 008 (already there), `harvest_countries` for the SRU query that returned the record (empty for snapshot-only records).
  - **The key change rebuilds silver.** The silver job drops a table without `record_key`, and its checkpoint, then replays all of bronze. Bronze keeps every record as received, so nothing is lost.
  - **Who runs it:** a manual workflow (`.github/workflows/bulk-load.yml`) per environment, as that environment's service principal: qa with one part as a smoke test, then prod with all parts. dev can also be loaded from the laptop.
- **Alternatives:** upload all 43 parts and filter in Spark (real Spark scale, but 10.5M XML records may exhaust the Free Edition quota and means ~10 GB through the Files API; worth repeating on a paid workspace); land the binary MARC (needs a new Spark reader); separate tables per channel (no migration, but gold would have to deduplicate the 80k shared works); loading prod from the laptop (breaks ADR-013: only service principals write qa and prod).
- **Consequences:** silver grows from 140k to ~700k records and covers 21 countries and the whole 20th century. The landing Volume, named after SRU, now holds both channels. `record_id` stays as the 001 of the kept version, so its meaning depends on the channel; joins use `record_key`. The snapshot ends in 2016: newer works keep coming from the daily SRU window only.
