# MetaFlow — metadata-driven GTM data framework

MetaFlow automates extraction, ingestion, transformation, monitoring and
governance of GTM data pipelines. Adding a source or entity should mostly
mean configuration plus a connector — not a new pipeline.

**Current state: runnable local MVP with ML scoring v2.** Salesforce/HubSpot
are simulated with synthetic files, storage is local filesystem, signal
classification is transparent rules behind an AI-ready interface (optional
local Ollama LLM, disabled by default), Gold companies carry both a
deterministic rule score and an ML probability, and the control plane runs
on SQLite by default or PostgreSQL via Docker. No real CRM APIs or AWS are
claimed yet.

> Design rule: deterministic code decides truth (dedupe, validation, sync,
> retries), AI proposes judgement (classification, enrichment, explanation),
> a human approves high-impact actions. AI consumes trusted Gold data; it
> does not fix poor upstream quality.

## Architecture

```text
Salesforce · HubSpot · APIs · Databases · Files   (simulated locally)
        |  source-specific connectors
Extraction layer  ->  landing zone (data.jsonl + manifest.json last)
        |  manifest = completion marker; checksum = duplicate guard
Bronze  append-only raw records + source/batch/ingestion metadata
        |
Silver  standardisation · dedupe · entity resolution · golden record · SCD1/SCD2
        |
Gold    business-ready companies · lead score · buying signals · explanation
        |
Analytics · lead scoring · AI agents (future, on trusted Gold)

PostgreSQL/SQLite control plane across everything:
  metadata   table_registry · schema_registry · configuration_versions
  control    file_registry · pipeline_checkpoints · pipeline_runs · layer_runs
  monitoring pipeline_events · pipeline_errors · retry_history
  data       bronze_records · quarantine_records · silver_companies · gold_companies
```

Key decisions:

- **Extraction ≠ ingestion.** Connectors publish files + manifest to a common
  landing zone; one source-agnostic ingestion engine loads Bronze.
- **Manifest last.** Downstream only trusts batches with a published manifest.
- **Bronze is append-only.** Raw arrivals are preserved for debugging/replay.
- **Silver owns quality.** Type conversion, country/domain standardisation,
  entity resolution by domain (normalised name fallback), golden record with
  backfill, quality flags instead of silent drops.
- **SCD2 by hash.** Deterministic SHA-256 over config-tracked columns;
  unchanged hash = no-op, changed hash = close old version, insert new.
  SCD1 is a config switch (`scd.type: 1`).
- **Idempotency everywhere.** Extraction dedupes by checksum, ingestion by
  `(source, entity, checksum)` + `(batch_id, line_number)`, Silver by hash.
  Running the demo twice creates zero duplicates.
- **Configuration over hardcoding.** Entities, columns, source mappings, SCD
  tracked columns and layers live in `config/` YAML, validated by Pydantic
  before any work starts.

## Run locally (no Docker needed)

Requires Python 3.12+.

```bash
uv sync --all-groups          # or: pip install -e . pytest ruff mypy
uv run python -m metaflow demo
uv run python -m metaflow demo   # second run: everything duplicate/unchanged
uv run python -m metaflow status
```

Expected demo result: Salesforce 8 + HubSpot 7 records → 15 Bronze records →
8 resolved Silver companies → 8 Gold companies, Acme/DataSphere scoring
90/100 by rules and 87/85 by ML, each with a "Call today because…"
explanation. The demo trains the ML model first if the artifact is missing,
so a fresh clone works with no extra step. Gold output is written to
`data/gold/companies.jsonl`; the SQLite control plane is `data/metaflow.db`;
the model artifact lives in gitignored `data/storage/models/`.

Other commands:

```bash
uv run python -m metaflow generate-sources
uv run python -m metaflow run --layer silver --layer gold   # independent layers
uv run python -m metaflow init-db
uv run python -m metaflow train-ml
uv run pytest -q
uv run ruff check src tests migrations
uv run mypy src/metaflow
```

## ML scoring v2 (and the small-LLM option)

The Gold layer has **8 companies**. That is far too little data to train ML,
and this project does not pretend otherwise. Instead, `train-ml` generates a
deterministic synthetic dataset of **4,000 companies** whose labels are noisy
Bernoulli draws from a hidden propensity function (ICP size, compliance
market, security/enterprise/growth signals, industry, source count,
data-quality flags, plus interactions and Gaussian noise), then trains an
interpretable **logistic regression** (scikit-learn) on a stratified
75/25 split. The deterministic rule score is deliberately **not** a feature,
so there is no target leakage; labels are probabilistic, not a rule replay.

Actual run (seed 42, 3,000 train / 1,000 test, 47.1% positive rate):

| Model | ROC-AUC | Precision | Recall | F1 | Brier |
|---|---:|---:|---:|---:|---:|
| Logistic regression (shipped) | 0.784 | 0.712 | 0.652 | 0.681 | 0.188 |
| Hist. gradient boosting (comparison) | 0.746 | 0.664 | 0.675 | 0.670 | 0.207 |

These metrics measure recovery of the synthetic generating process, **not**
real-world deal prediction. Circularity limit: the synthetic propensity
encodes the same GTM beliefs as the rule score, so agreement between ML and
rules is expected and proves nothing about real buyers. Replace synthetic
labels with real CRM won/lost outcomes before trusting this in production.

Gold rows now carry `ml_score` (0–100 probability), `ml_probability`,
`ml_action`, `ml_top_features` (largest coefficient × standardised-value
contributions), `ml_model_version` and `ml_explanation`, alongside the rule
`lead_score`. If the model artifact is missing, Gold still builds with
`ml_method: rules-fallback…` and null ML fields.

```bash
uv run python -m metaflow train-ml   # retrain; writes data/storage/models/
uv run python -m metaflow demo       # auto-trains once if artifact missing
```

Model binary + metadata JSON are written to gitignored
`data/storage/models/lead_scorer.pkl` / `.json` and never committed.

**Small LLM:** no LLM is downloaded or trained. An optional Ollama signal
classifier sits behind the same interface, disabled unless
`METAFLOW_OLLAMA_MODEL` is set (endpoint `METAFLOW_OLLAMA_URL`, default
`http://localhost:11434`). It enforces strict JSON validation and a 5-second
timeout, and falls back to rules on any error. It is not tested against a
live Ollama instance in this repo.

## Run with PostgreSQL

```bash
docker compose up -d
cp .env.example .env
export DATABASE_URL=postgresql+psycopg://metaflow:metaflow@localhost:5432/metaflow
uv run alembic upgrade head
uv run python -m metaflow demo
```

PostgreSQL uses real schemas (`metadata`, `control`, `monitoring`, `bronze`,
`silver`, `gold`); SQLite maps schema names away so identical models run
locally. File storage and the database cannot share one transaction, so
manifests, the file registry and idempotent operations reconcile partial
publication failures.

## Demo scenario and failure behaviour

Input: Salesforce and HubSpot both send companies, with duplicates, casing
and whitespace differences, missing domains/countries, employee counts as
strings (`"200 employees"`) and invalid values (`"Unknown"`).

| Scenario | Behaviour |
|---|---|
| Same extraction twice | Checksum match → `duplicate`, no new batch |
| Same pipeline rerun | 0 Bronze added, Silver unchanged, Gold stable |
| Invalid JSONL / checksum mismatch | File quarantined with reason, nothing loaded |
| Silver fails | Bronze intact; rerun Silver independently |
| Company attributes change | New SCD2 version, old row closed with `effective_to` |
| Duplicate companies across CRMs | One golden record, all source IDs retained |
| Invalid employee count | `null` + quality flag, record still resolved |

## Continuous integration

Two GitHub Actions workflows protect the project:

- **Python quality checks** runs the complete pytest suite and Ruff on pushes
  to `main` and pull requests.
- **MetaFlow demo smoke test** runs the actual demo through both
  `python -m metaflow demo` and the installed `metaflow demo` command,
  checks the control-plane status, and runs the end-to-end regression test
  that verifies expected Gold output and idempotency on a second run. It runs
  on pushes to `main`, pull requests targeting `main`, and manual dispatch.

The demo workflow uses a dedicated SQLite database and a fresh GitHub runner,
so it does not depend on local developer state.

## Project structure

The Python package is grouped by architectural responsibility. The pipeline
stages live together; concrete database and storage implementations are kept
away from orchestration and business transformations.

```text
src/metaflow/
  __main__.py                  Python module entry point
  application/
    orchestrator.py            Coordinates configured pipeline runs
  interfaces/
    cli.py                     Command-line interface
  config/                      YAML loading and Pydantic configuration models
  core/                        Shared logging and retry utilities
  pipeline/
    extraction/
      connectors/              Source-specific extraction adapters
      manifests/               Batch manifest models and builders
      simulator.py             Synthetic CRM source-file generator
      manager.py               Extraction lifecycle and publication
    layers/
      bronze.py                Manifest validation, quarantine and raw ingestion
      silver.py                Canonicalisation, identity resolution and SCD
      gold.py                  Business-ready output and scoring enrichment
  infrastructure/
    database/                  SQLAlchemy models, sessions and repositories
    storage/                   Storage interface and local filesystem adapter
  intelligence/                Rules, ML scoring and optional LLM classification

config/                        Framework, entity registry and table definitions
data/source_simulator/         Bundled local Salesforce/HubSpot sample inputs
examples/                      Small standalone usage examples
migrations/                    Alembic migrations
tests/
  unit/                        Isolated unit tests
  integration/                 Cross-component pipeline tests
  e2e/                         End-to-end CLI/pipeline tests
.github/workflows/             CI quality checks
```

### How to navigate the code

- Start with `interfaces/cli.py` to see the available commands.
- Read `application/orchestrator.py` to understand how a run is coordinated.
- Follow `pipeline/extraction` → `pipeline/layers/bronze.py` →
  `pipeline/layers/silver.py` → `pipeline/layers/gold.py` to trace data flow.
- Look in `infrastructure` for database and file-storage implementations.
- Look in `intelligence` for deterministic signals, ML scoring and the
  optional local-LLM classifier.
## Configuration-driven execution and reliability hardening

The reliability branch makes several of the framework's existing design
intentions operational:

- Enabled entities are resolved through the entity registry. Extraction sources
  are enumerated from each entity's YAML sources mapping rather than a fixed
  Salesforce/HubSpot tuple. With the current local connector, each source is
  expected at data/source_simulator/<source>/<entity>.jsonl.
- Per-entity layer switches are honoured. Silver and Gold currently have
  company-specific implementations; enabling those layers for another entity
  fails explicitly until a handler and entity-specific persistence model exist.
- Bronze ingestion validates files as a stream, verifies size and checksum,
  then inserts bounded batches. A file's Bronze rows and its FileRegistry status
  are committed together in one database transaction.
- Malformed manifests and invalid data files are recorded in quarantine rather
  than silently disappearing from discovery.
- Manifest file paths are constrained to the landing root to prevent a crafted
  manifest URI from reading files outside the landing zone.
- Silver scans Bronze with bounded result fetching and can bridge a name-only
  Silver identity to a domain key only when the accumulated source history
  yields exactly one matching domain. Ambiguous names are deliberately not
  auto-merged.
- Employee-count parsing rejects ranges, decimals, and magnitude expressions
  instead of accepting the first number as if it were an exact count.
- Gold's source_count counts distinct source systems rather than the number
  of source records. Layer failures are recorded with their layer/entity
  context after rolling back any failed database transaction.

### Current scope after this hardening

This is still a local, single-process MVP. The local-file connector is the only
implemented connector; the storage adapter is still local filesystem; Silver
groups canonical rows in process memory; Gold is implemented only for
companies; and there is no distributed lock, work queue, scheduler, or
checkpoint-driven resume. The new bounded Bronze ingestion and Bronze query
fetching improve memory behaviour, but they do not make the whole pipeline a
distributed large-data engine. Real CRM APIs and production ML labels remain
future work.

## AWS roadmap (step 2, not built yet)

- **S3** landing/Bronze/Gold storage behind the existing storage abstraction
- **API Gateway + Lambda** webhook ingestion, signature verification, fast 200
- **SQS** retry queue + dead-letter queue for failed files/syncs
- **EventBridge** scheduled extraction/discovery
- **RDS PostgreSQL** control plane (same schemas/models)
- **CloudWatch** logs/metrics/alarms on pipeline events and quarantine rate
- **Secrets Manager + least-privilege IAM**, billing alerts before anything runs
- Real Salesforce/HubSpot API connectors and a real CRM sync target
- LLM signal classification behind the existing interface, with prompt/output/
  confidence/cost logging and rules as fallback; human approval for CRM writes
- GDPR basics for EU lead data: lawful basis, retention, erasure path

## Honest limitations

- Sources are synthetic files, not Salesforce/HubSpot APIs.
- One entity (`companies`) is enabled end-to-end; `contacts` is config-only.
- Entity resolution is exact-key (domain/name), not fuzzy/ML matching.
- ML scoring is trained on synthetic labels (8 Gold rows cannot train a model);
  metrics do not measure real-world deal prediction. Optional Ollama LLM
  classifier is env-gated, off by default, and untested against live Ollama.
- Local filesystem storage only; no S3 adapter yet.
- Single-process orchestrator; no distributed execution or locking yet.
- PostgreSQL path is implemented and migration-tested on SQLite; verify
  against Docker PostgreSQL on a machine with Docker before claiming it.
