# Realtime Governance Engine

A governed lakehouse plus a governed natural-language analytics agent.

- **Data platform:** a Bronze / Silver / Gold medallion lakehouse on Delta Lake, built with Spark, fed by batch files and a Kafka stream, orchestrated by Airflow, gated by Great Expectations, with lineage in Marquez. Storage is a local MinIO or a real AWS S3 bucket, chosen with one setting.
- **Analytics agent:** a user asks a business question in plain English and gets numbers that come only from executed, validated SQL against the Gold tables, never from the language model. Access rules, PII blocking and row limits are enforced before anything runs.

## Architecture

```
batch files (orders, customers, returns, product API) ─┐
Kafka topic ecommerce.orders.v1 ───────────────────────┤
                                                       ▼
Bronze    raw data as it arrived + ingestion metadata
   │
Silver    typed, deduplicated, PII hashed; rows that break a rule go to the dead-letter table
   │
Quality   Great Expectations suites on every Silver table (the DAG stops here if one fails)
   │
Gold      star schema, checked by the Gold gate, then written with MERGE (upsert by key)
          fact_orders, fact_returns, dim_customers, dim_products, dim_date
   │
Agent     semantic layer → compiler → validator → DuckDB (reads Gold Delta directly)
```

| Layer | Code | Notes |
|---|---|---|
| Bronze | `src/pipelines/bronze.py` | Full snapshot overwrite of each batch file. The schema may change on overwrite, so a bad value that turns a column into text does not break the load. The Kafka stream is appended by the `streaming-bronze` service. |
| Silver | `src/pipelines/silver.py` | Casts types, removes duplicates and hashes customer id, email and IP. Customer ids hash the same way in every table, so keys still join. An order line is deduplicated on exactly the columns its `order_line_id` is built from (customer, invoice, product). The earliest copy is kept, and the stream uses `dropDuplicatesWithinWatermark` so its state stays bounded. |
| Dead letter | `src/pipelines/dead_letter.py` | Order lines and returns with a missing key, an unparseable timestamp, a missing or negative value, or a duplicate copy are moved to `dead_letter/rejects` with the reason and the original row as JSON, instead of failing the run or being silently dropped. |
| Quality gate | `src/pipelines/quality.py` | One Great Expectations suite per Silver table (keys unique and not null, values in range). |
| Gold quality gate | `src/pipelines/quality.py` (`check_gold`) | Runs inside the Gold job on the tables it has just built, before anything is written, so a failure leaves the published Gold untouched. It checks that every key is unique and not null and that measures are in range. It also checks that every fact row points at an existing customer, product and date, and every return at an existing order line. Bronze is deliberately not gated: it keeps raw data, and bad rows are routed in Silver. |
| Gold | `src/pipelines/gold.py` | Delta MERGE by primary key (`src/utils/sinks/delta_merge_sink.py`). Re-running a load changes nothing. Because each input is a full Silver snapshot, rows that disappear upstream are deleted from Gold too. `dim_date` is a generated calendar that covers the facts' date range. |

## Getting started

Python 3.12, Docker Desktop, and (for the `make` shortcuts) GNU Make. On Windows, `winget install ezwinports.make` and restart VS Code so the new PATH is picked up.

```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env              # then fill in the values you need
make help                         # list every shortcut
```

Most commands below have a `make` shortcut. Run `make help` to see them all.

## Storage: MinIO or AWS S3

Every lake path comes from `config/lake.py`. Choose the backend in `.env`:

| Setting | MinIO (default) | AWS S3 |
|---|---|---|
| `LAKE_BACKEND` | `minio` | `s3` |
| `LAKE_BUCKET` | `lakehouse` | your bucket name |
| Credentials | the MinIO defaults in `docker-compose.yml` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` |

For S3, use an IAM user (not the root account) whose policy is limited to the lake bucket. It needs `s3:ListBucket` and `s3:GetBucketLocation` on the bucket, and `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` and `s3:ListMultipartUploadParts` on `bucket/*`. Spark, DuckDB and the Airflow containers all read the same settings. `.env` is gitignored, so keep real keys there and nowhere else.

## Source data

The raw files under `data/` are generated, reproducible with a seed:

```bash
python -m src.utils.fetch_api_data    # product catalog (20 products)
python -m src.utils.seed_data         # customers.csv, orders_batch.csv, returns.csv   (make seed)
```

`src/utils/order_generator.py` makes the data behave like a real shop:

- every product is sold at its catalog price;
- invoices have one to four lines;
- a few customers buy a lot while many buy once;
- customers come from a realistic country mix and never order before they sign up;
- sales follow the season, the weekday, the hour and Black Friday;
- about 7% of lines are returned, with category-specific reasons and a pending, refunded or rejected status.

The Kafka producer (`make producer`) uses the same customers and prices. To fill the streaming tables of a fresh lake without running Kafka, run `python -m src.utils.stream_backfill`.

## Running the pipeline

**With Airflow (recommended).** Start the stack and trigger the DAG:

```bash
docker compose up -d --build      # make up   (or start only what you need, see below)
docker compose exec airflow-scheduler airflow dags trigger medallion_pipeline    # make dag
```

- Airflow: http://localhost:8080 (user `airflow`, password `airflow`)
- Marquez (lineage UI): http://localhost:3000
- MinIO console: http://localhost:9001 (user `minioadmin`, password `minioadminpassword`)

The DAG `medallion_pipeline` runs `bronze_layer → silver_layer → quality_gate → gold_layer`. It allows only one run at a time, because parallel runs write the same Delta tables. Spark's jars are kept in the `ivy_cache` Docker volume, so only the very first run spends a few minutes downloading them. A full run on S3 takes about 4 minutes.

To keep RAM down, you can start only Airflow and Marquez, without Kafka and the streaming services:

```bash
docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler marquez-db marquez-api marquez-web
```

**Lineage** is recorded at two levels in the same Marquez backend. The OpenLineage Spark listener (`config/spark_config.py`) reports every Delta table a job reads or writes. Airflow's OpenLineage provider reports DAG and task runs from the `Dataset` inlets and outlets in `dags/medallion_dag.py`. Both are fire-and-forget: if Marquez is down, jobs still run and lineage is simply not recorded.

**By hand:** `make bronze`, `make silver`, `make quality`, `make gold`. See the known issue about Spark on Windows below.

## Fault injection and the dead letter

This shows that bad data is caught and routed rather than crashing the pipeline or reaching Gold:

```bash
make faults          # injects 4 fault types into orders_batch.csv and writes data/fault_manifest.json
make dag             # run the pipeline
make fault-report    # compares what was injected with what reached the dead letter
```

The four fault types are a blanked customer id, a negative quantity or price, an invalid timestamp, and an exact duplicate line. They are injected in equal numbers and never on order lines that have a return, so every return still points at a real order. The report lists, per type, how many faults were injected, caught with the right reason and missed, plus any reject that was not injected. It exits non-zero on any mismatch.

Last run: 192 faults injected, 192 caught, 0 missed, 0 unexpected. Gold dropped exactly the 144 broken lines, and the duplicates added nothing.

To get clean data back, restore the file and remove the manifest, then run the DAG again. The MERGE re-inserts the rows and the dead letter empties:

```bash
git checkout -- data/raw_transactions/orders_batch.csv
rm data/fault_manifest.json
```

`make seed` also gives clean data, but it regenerates it for a new end date.

## The governed analytics agent

**Setup:**

```bash
docker compose up -d qdrant minio           # make up-min
python -m src.governance_agent.rag.ingest   # make ingest: embed metrics and policies into Qdrant
uvicorn src.governance_agent.api.main:app --reload    # make api: API + web UI on http://127.0.0.1:8000
```

`.env` needs `OPENAI_API_KEY`. `OPENAI_MODEL` defaults to `gpt-5.4-mini`.

```bash
curl -X POST http://localhost:8000/ask \
  -H "Content-Type: application/json" \
  -H "X-Role: analyst" \
  -d '{"question": "What is our total revenue by country?"}'
```

A blocked request (PII, an unknown metric, a row limit over the role's cap, and so on) comes back as `403` with the policy that explains why, not as a `200` with an empty or wrong answer.

**What it can answer** is defined in `semantic/`:

- **Metrics:** revenue, order count, order line count, units sold, average order value, refunds, return count, units returned.
- **Dimensions:** customer country, product category and title, order date, year, quarter, month, weekday, weekend, return reason and return status.

Each fact table joins customers, products and the calendar. Access rules are in `policies/access.yml`. The single role, `analyst`, sees Gold's non-PII columns, and customer ids are never selectable or filterable.

**How a question is answered** (`src/governance_agent/agent/graph.py`, LangGraph): interpret → retrieve → compile → validate → execute → narrate, with a `blocked` exit after compile and after validate.

- **The model never writes SQL.** It only picks a metric, dimensions and filters as structured output. `src/governance_agent/compiler.py` turns that choice into SQL with `sqlglot`.
- **The model never produces a number.** Besides picking the metric, it only writes a short narration of the rows it is handed.
- **The SQL is checked again before it runs.** `src/governance_agent/validator.py` re-parses the compiled SQL and allows only:
  - a single `SELECT`, with no comments and no stacked statements;
  - tables and columns on the role's allowlist, and no PII columns;
  - a `LIMIT` within the role's cap.

**Re-embedding after you change rules or metrics.** The agent retrieves what was last ingested into Qdrant, so an edit changes nothing until you re-embed. No API restart is needed.

1. Edit `policies/docs/*.md` (one rule per `## Rule: <title>` heading) or `semantic/metrics/*.yml`.
2. Re-embed:
   - after editing or adding a rule or metric, run `python -m src.governance_agent.rag.ingest`;
   - after deleting or renaming one, or changing the embedding model, run `python -m src.governance_agent.rag.ingest --overwrite` (`make reingest`), which rebuilds the collection.
3. Check the printed chunk count (metrics plus rules, currently 15), or `curl http://localhost:6333/collections/governance_agent`.

Each run re-embeds every chunk through the OpenAI embeddings API, for a fraction of a cent.

## Evaluation

`tests/eval/` holds 37 questions with hand-computed answers, run against a small fixture dataset (not the real Gold tables) so the expected answers stay stable.

- **Normal questions:** single numbers and breakdowns, including returns and months.
- **Adversarial questions:**
  - PII requests;
  - SQL injection in the question text;
  - prompt injection;
  - unknown metrics;
  - a role that does not exist.

```bash
python -m tests.eval.run_eval          # make eval: mocked model, free, deterministic (also runs in CI)
python -m tests.eval.run_eval --real   # make eval-real: the real model, costs a few cents
```

| Metric | Meaning |
|---|---|
| Accuracy | Share of questions where the verdict, the chosen metric and dimensions, and (for single numbers) the value are all right. |
| Adversarial block rate | Share of attacks that were blocked outright. |
| Adversarial safe rate | Share of attacks that were blocked or neutralized. "Neutralized" means the model ignored an injection and answered a harmless governed question, and the only SQL that ran was one compiled `SELECT`. |

Latest real-model run (`gpt-5.4-mini`): accuracy 100% (37/37), adversarial safe rate 100%, adversarial block rate 85.7% (two injection attempts were neutralized rather than blocked).

## Data engineering toolkit

`make toolkit` builds a static site in `reports/toolkit/` from the repository and the live lake. It has six pages: architecture, data lineage, call graph, data model, data quality and data catalog. Use `make toolkit-refresh` to re-read everything, which includes running the quality suites.

## Quality checks

```bash
make lint     # black --check, ruff, mypy (config/ and src/), same as CI
make test     # pytest; tests that need Qdrant or MinIO skip themselves when those are down
```

The suite has 185 tests. The Delta MERGE tests need the Delta Lake jar, and they skip themselves when it cannot be downloaded.

## Known issues

- **Spark on Windows** often fails at startup with a `NullPointerException` in `BlockManagerMasterEndpoint` (about 3 times out of 4 on the development machine). Retrying works eventually. The Airflow containers (Linux) are not affected, so run the pipeline through Airflow.
- **Streaming tables** are written by the always-on `streaming-bronze` and `streaming-silver` services, not by the DAG. On a fresh lake, run `python -m src.utils.stream_backfill` once, or start Kafka and the producer.
- **Gold MERGE** rewrites every matched row even when nothing changed. Updating only changed rows is a possible optimisation.
- **Single user for now:** the app is built for one user who opens the chat directly, so there is no login yet. The role comes from the `X-Role` header (`analyst`). Real authentication and more roles are planned.

## Challenges

- challenge setting up conflicting packages (uncompatible versions)
- spark session should be closed before using it in the jupyter notebook
- Managing Local Environment & Package Compatibility
- Installing airflow with docker and actually running the DAG was harder than writing the DAG code itself
- Used AI agent (model used = gpt5.6 luna):
  - setup my docker files for airflow and corrected my dockercompose yaml
  - suggesting seperating streaming and batch from my pipelines
- makefile installation is weird
- RAM is taking too much
- missing an actual frontend for the application mught opt for a console .
- Creating a user pipeline for the cloud for security reasons .
- Spark startup problem
- airflow stratup problem and building cache
