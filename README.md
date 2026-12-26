# MetaFlow — metadata-driven GTM data framework

MetaFlow automates extraction, ingestion, transformation, monitoring and
governance of GTM data pipelines. Adding a source or entity should mostly
mean configuration plus a connector — not a new pipeline.

**Current state: runnable local MVP.** Salesforce/HubSpot are simulated with
synthetic files, storage is local filesystem, signal classification is
transparent rules behind an AI-ready interface, and the control plane runs on
SQLite by default or PostgreSQL via Docker. No real CRM APIs, AWS, or LLM are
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
90/100 with a "Call today because…" explanation. Gold output is written to
`data/gold/companies.jsonl`; the SQLite control plane is `data/metaflow.db`.

Other commands:

```bash
uv run python -m metaflow generate-sources
uv run python -m metaflow run --layer silver --layer gold   # independent layers
uv run python -m metaflow init-db
uv run pytest -q
uv run ruff check src tests migrations
uv run mypy src/metaflow
```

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

## Project structure

```text
config/                 framework.yml · registry.yml · tables/companies.yml (+ contacts, disabled)
src/metaflow/
  config/               Pydantic models + YAML loader
  core/                 structured JSON logging, retry/backoff
  extraction/           base, local-file connector, manager, manifests, source simulator
  storage/              storage abstraction + local filesystem
  database/             SQLAlchemy models, engine/session, repositories
  ingestion/            manifest discovery -> Bronze, quarantine
  layers/               Silver (resolution/SCD), Gold (score/signals)
  ai/                   signal classifier interface + rules fallback + scoring
  orchestrator.py       layer coordination, run/checkpoint tracking
  cli.py                demo | run | status | init-db | generate-sources
migrations/             Alembic (initial control-plane migration)
tests/                  unit · integration · e2e
docker-compose.yml      PostgreSQL 16
```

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
- Scoring is deterministic rules; no LLM is integrated.
- Local filesystem storage only; no S3 adapter yet.
- Single-process orchestrator; no distributed execution or locking yet.
- PostgreSQL path is implemented and migration-tested on SQLite; verify
  against Docker PostgreSQL on a machine with Docker before claiming it.
