# Postcard Company — Dataform

![CI](https://github.com/cnstlungu/postcard-company-dataform/actions/workflows/ci.yml/badge.svg)

A **Dataform v3** example project for an imaginary postcard company that sells directly and through resellers across Europe. It demonstrates real-world patterns for building a data warehouse on **BigQuery** using Dataform.

This project is the Dataform equivalent of [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart) (dbt-core + DuckDB).

> **Disclaimer:** This is an example project provided for educational purposes only, made available as-is without any warranties or guarantees. All data is artificially generated using the [Faker](https://faker.readthedocs.io/) library — any resemblance to real persons, companies, or transactions is purely coincidental. The project is not intended for production use.

---

## What it demonstrates

- **Clear separation of concerns** across five layers: source ingestion (`raw_input`) is kept strictly separate from normalization (`raw`), business logic (`staging`), warehouse modelling (`core`), and business-rule consumption (`analytics`)
- **GCS external tables defined in SQL** — source ingestion is part of the Dataform DAG, not a separate pipeline step. Includes both explicit schema and auto-detect patterns, with an explanation of when each applies
- **Multi-source customer unification** — direct customers and two reseller types with different column schemas are merged and deduplicated into a single `dim_customer`, with surrogate keys derived from the appropriate source identifiers
- **Incremental models done right** — `uniqueKey`, watermark-based filtering, `QUALIFY ROW_NUMBER()` deduplication to handle late-arriving duplicates, BigQuery partitioning and clustering
- **No external dependencies for surrogate keys** — `TO_HEX(MD5(...))` implemented once in `includes/helpers.js`, no packages required
- **Unambiguous `ref()` calls** — every reference uses the two-argument `ref("dataset", "table")` form, preventing silent resolution errors when table names collide across layers
- **Unit tests** — `dataform test` executes model logic against mock input tables in BigQuery; a live connection is required but no production data is touched
- **Zero hardcoded configuration** — GCP project and GCS path are driven by `workflow_settings.yaml` vars, keeping the repo clean to commit and share

---

## Data model

![Data Model](resources/data_model.png)

### Layers

| Layer | Dataset | Description |
|---|---|---|
| `raw_input` | `postcard_company_raw_input` | External tables over GCS Parquet files |
| `raw` | `postcard_company_raw` | Views that normalize column names and add `loaded_timestamp` |
| `staging` | `postcard_company_staging` | Cleaned, typed, deduplicated, surrogate-keyed models |
| `core` | `postcard_company_core` | Dimensions and fact table ready for consumption |
| `analytics` | `postcard_company_analytics` | The core layer with the business rules applied, for people and agents who ask questions. See [Asking questions of the data](#asking-questions-of-the-data) |

### Dimensions
- `dim_channel`
- `dim_customer`
- `dim_date`
- `dim_geography`
- `dim_product`
- `dim_sales_agent`

### Facts
- `fact_sales` — incremental, partitioned by month, clustered by channel and sales agent

---

## Prerequisites

- [Google Cloud SDK](https://cloud.google.com/sdk/docs/install) (`gcloud` + `gsutil`)
- [Dataform CLI](https://cloud.google.com/dataform/docs/use-dataform-cli) installed (`npm i -g @dataform/cli`)
- A GCP project with BigQuery enabled
- A GCS bucket to store the Parquet source files
- Python 3.10+ (for the data generator)

---

## Getting started

### 1. Authenticate with GCP

```bash
gcloud auth application-default login
```

### 2. Configure the project

`workflow_settings.yaml` is not tracked, because it ends up holding your real
project and bucket. Copy the template and edit your copy:

```bash
cp workflow_settings.yaml.example workflow_settings.yaml
```

Then set your GCP project ID and GCS bucket path:

```yaml
defaultProject: your-gcp-project-here
vars:
  gcs_parquet_path: gs://your-bucket-here/parquet
```

### 3. Set up Dataform credentials

Create `.df-credentials.json` in the project root:

```json
{
  "projectId": "your-gcp-project-here",
  "location": "EU"
}
```

> Change `location` to match where your BigQuery datasets should be created.

### 4. Generate source data

```bash
cd generator
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python generate.py
cd ..
```

Output lands in `generator/output/`. The generator produces:

| File | Rows | Description |
|---|---|---|
| `main.parquet` | 100,000 | Direct sales transactions (see `N_TRANSACTIONS` below) |
| `resellers_type1.parquet` | 100,000 | 2 resellers × 50,000 transactions each |
| `resellers_type2.parquet` | 100,000 | 2 resellers × 50,000 transactions each |
| `customers.parquet` | 100,000 | Direct customer records |
| `products.parquet` | 500 | Product catalogue |
| `channels.parquet` | 3 | Sales channels |
| `resellers.parquet` | 4 | Reseller reference data |

`fact_sales` holds one row per source transaction, so a full pipeline run
produces `N_TRANSACTIONS` + 200,000 rows.

#### Generator settings

All of these are environment variables, and all have defaults — the generator runs
with none of them set.

| Variable | Default | Effect |
|---|---|---|
| `SEED` | `42` | Seeds `random` and `Faker`. Change it for a different but equally repeatable dataset. |
| `N_TRANSACTIONS` | `100000` | Direct sales transactions. The reseller feeds are a fixed 100,000 rows each. |
| `DATA_WINDOW_MONTHS` | `24` | How far back the sales window reaches from `DATA_END_DATE`. |
| `DATA_END_DATE` | today | Last day of the sales window, inclusive. Pin it to an ISO date to reproduce an earlier dataset. |
| `QUIRKS` | `0` | Set to `1` to plant refunds, test accounts and a price increase. See [Planted quirks](#planted-quirks). |
| `PRICE_CHANGE_DATE` | first of the month about eight months before `DATA_END_DATE` | With `QUIRKS=1`, the day the price increase takes effect. |

```bash
# A smaller dataset for a quick run.
N_TRANSACTIONS=50000 python generator/generate.py

# Exactly the dataset that a run on 13 September 2026 produced.
SEED=42 DATA_END_DATE=2026-09-13 python generator/generate.py
```

`SEED` on its own is not enough to reproduce a dataset. The sales window ends on
`DATA_END_DATE`, which defaults to today, so the same seed yields different dates
on different days. Pin `DATA_END_DATE` as well and the parquet files come out
byte for byte identical.

The window also has to stay inside `dim_date`, whose range is declared once in
[`includes/calendar.js`](includes/calendar.js) and mirrored by `CALENDAR_START` /
`CALENDAR_END` in the generator. Sales outside that calendar would produce
`fact_sales` rows whose `bought_date_key` joins to nothing and fail
`assert_fact_sales_date_key_valid`, so the generator refuses to run and names the
setting to change. To model a longer history, widen the calendar in both files —
CI checks that they, and the compiled `dim_date`, agree.

#### Planted quirks

A default run produces a tidy dataset: every order is `completed`, every customer
is a customer and prices never move. `QUIRKS=1` layers on the things a real team
knows about its data and the schema does not say. It is meant for demonstrating
what happens when someone who has only read the schema, such as an AI agent, is
asked a business question.

```bash
QUIRKS=1 python generator/generate.py
```

| Quirk | What is generated | What it does to a naive query |
|---|---|---|
| Refunds and cancellations | About 4% of orders are `refunded` and 2% `cancelled`, carried into `fact_sales.order_status`. Reseller 1002 refunds about 15%. | Summing `total_amount` counts money that was returned or never taken. Ranking resellers by gross sales flatters reseller 1002. |
| Test accounts | 20 internal QA accounts, recognisable only by their `@postcardco.test` email, place 150 direct orders each. They test the bulk checkout, so each order is 20 to 100 cards where a real one is 1 to 6. | Average order value comes out about a fifth too high, and looks entirely plausible. The top customers by revenue are all QA accounts. |
| Price increase | 40% of products go up by 0.30 to 0.80 on `PRICE_CHANGE_DATE`. The products feed keeps only the current price. | `product_price` in `dim_product` and `fact_sales` is the current price, so `qty * product_price` overstates sales made before the increase. `total_amount` is right. |

Quirks draw from their own random stream. With the same `SEED` and
`DATA_END_DATE`, the base transactions are the same with and without them: the
same customers, products, dates and quantities.

`fact_sales` then holds `N_TRANSACTIONS` + 203,000 rows.

To check the generator after changing it:

```bash
python generator/checks.py
```

### 5. Upload Parquet files to GCS

```bash
gsutil -m cp generator/output/*.parquet gs://your-bucket-here/parquet/
```

### 6. Run the pipeline

```bash
# Run everything
dataform run

# Run a single action
dataform run --actions postcard_company_core.fact_sales

# Run all actions with a specific tag
dataform run --tags staging

# Full refresh of an incremental model (rebuilds from scratch instead of merging)
dataform run --full-refresh

# Full refresh of one specific incremental model
dataform run --full-refresh --actions postcard_company_staging.staging_reseller_type1_sales

```

### 7. Schedule the pipeline

In BigQuery Dataform, create a workflow configuration that runs the daily schedule tag:

```text
Tag: schedule_daily
Include dependencies: true
Include dependents: false
Full refresh: false
```

The `schedule_daily` tag is applied across the build definitions so the daily workflow can be selected directly by tag. Dataform still respects the DAG order, so the scheduled run builds the warehouse layers:

```text
sources -> raw -> staging -> core -> analytics
```

Standalone assertions in `definitions/assertions/` keep the `assertions` tag, while built-in dimension uniqueness, non-null, and row-condition assertions declared in `core/dim/` run alongside the tables they guard. If you want a separate validation workflow for the standalone assertions after the daily build, schedule or trigger:

```text
Tag: assertions
Include dependencies: true
Include dependents: false
Full refresh: false
```

Use a manual full-refresh workflow with the same tag when you need to rebuild incremental tables:

```text
Tag: schedule_daily
Include dependencies: true
Include dependents: false
Full refresh: true
```

Note: `dim_product` is implemented as an operations-based SCD2 table, so a full refresh does not automatically reset its history. Drop and recreate it intentionally if you need a clean product dimension rebuild.

#### After a change that adds a column

An incremental run merges into the columns the table already has. A column
added to an incremental model is left out without an error, and the first model
downstream that selects it fails with `Unrecognized name`. Run one full refresh
after pulling such a change:

```bash
dataform run --full-refresh
```

`order_status` is such a column. Datasets built before it existed need this
once, after regenerating and uploading the Parquet files so that the feeds
carry a status: `staging_transactions_main`, `staging_reseller_type1_sales`,
`staging_reseller_type2_sales` and `fact_sales` are all incremental. Nothing is
lost by it, since every run reloads the feeds in full.

---

## Asking questions of the data

The core layer records what happened. It does not say what the business means
by a sale, a customer or a year, and a query written from the schema alone gets
those wrong while running perfectly. `QUIRKS=1` on the generator makes the gap
visible; the `analytics` layer closes it.

### The analytics layer

| Table | What it is |
|---|---|
| `sales` | One row per sale: completed orders from real customers. Refunds, cancellations and test accounts are already gone. |
| `orders_including_refunds` | Every order with its status, for questions about refunds. Partitioned by month of `order_date`. |
| `customers` | One row per person with at least one sale. |
| `products` | The catalogue, with the city on each card under its English name. |
| `calendar` | Days with fiscal year and quarter, and whether the month's data is complete. |

The rules it applies live in [`includes/house_rules.js`](includes/house_rules.js):
which accounts are tests, and when the financial year starts. Every column has a
description, kept in [`includes/analytics_docs.js`](includes/analytics_docs.js),
and columns are named for what they mean: `buyer_country` and
`postcard_country` in place of one `geography_key`, `unit_price_paid` and
`current_list_price` in place of one `product_price`.

`assert_analytics_sales_reconcile` checks the layer against `fact_sales` on
every run.

To let an agent query this layer and nothing else, grant its service account
access to the `postcard_company_analytics` dataset only, and authorise that
dataset's views on `postcard_company_core`.

### Scoring an agent

[`agent/`](agent/) holds what an agent needs beyond the schema, and a way to
check whether it helped:

| File | Purpose |
|---|---|
| `agent/instructions.md` | What the data cannot say for itself: what the words mean, how periods are compared, what to state in an answer. |
| `agent/evals.py` | Business questions, each with the query that computes the right answer and the wrong answers a schema-only reading arrives at. |
| `agent/score.py` | Runs an agent's SQL in BigQuery and compares the result with the answer key. |

```bash
# The answer to each question, and each known wrong answer
python agent/score.py key

# Score the reference queries: a schema-only reading of core, then the analytics layer
python agent/score.py reference

# Score a live agent at three levels of preparation
python agent/score.py run --agent-cmd 'your-agent-command'
```

An agent is any command that reads a prompt on stdin and prints a reply
containing one SQL query. `run` asks each question three times: with every layer
of the warehouse visible, with only the analytics layer, and with the analytics
layer plus `agent/instructions.md`. A wrong answer is reported as the mistake it
matches, for example "counted the direct-sales feed only". Queries, answers and
bytes scanned are saved under `agent/results/`. Add `--name codex` (or any
label) to keep each agent's run in its own folder, `agent/results/codex/`.
`python agent/score.py rescore --name codex` judges a saved run again, by
running its saved queries without asking the agent.

Each question is a separate call to the agent command, made from an empty
directory. For a fair comparison, give the command no tools and no saved
context, and name the model in it.

The scorer runs the agent's SQL under your own `bq` credentials. It runs a
reply only when BigQuery classifies it as a single `SELECT`, and with a cap on
bytes billed; anything else, such as a `DROP` or a script, is recorded as an
error and not run.

The scorer needs the `bq` CLI and no Python packages. Add `--suffix demo` when
the datasets were built with `dataform run --schema-suffix demo`. The questions
assume data generated with `QUIRKS=1` and a `DATA_END_DATE` of today, since
several of them are about the current month. One asks about 2025 and assumes
the price increase came after it, which holds for a `DATA_END_DATE` from
September 2026 to December 2027 with the default `PRICE_CHANGE_DATE`. When the
data has no answer to a question, the scorer says so and reports that question
as an error instead of a miss.

For "up or down, and by what percent", the direction is part of the answer: a
percentage with the wrong sign is wrong, and one without a sign counts only
when another column says `up` or `down`.

### Trying it end to end

```bash
# 1. Data with the planted quirks, ending today
QUIRKS=1 python generator/generate.py

# 2. Upload it and build every layer into datasets suffixed _demo
gsutil -m cp generator/output/*.parquet gs://your-bucket-here/parquet/
dataform run --schema-suffix demo

# 3. The answer key, then the two reference readings
python agent/score.py key --suffix demo
python agent/score.py reference --suffix demo

# 4. Your own agent, at all three levels
python agent/score.py run --suffix demo --agent-cmd 'your-agent-command' --name my-agent
```

### Why an answer is wrong

[`agent/wrong_answers_explained.sql`](agent/wrong_answers_explained.sql) takes
five of the questions and shows, for each, the query a schema-only reading
arrives at, a query that reveals what it missed, and the same question asked of
the analytics layer. It ends with three ways to total one month of sales that
return the same number and scan very different amounts of data.

### Recorded runs

[`agent/recorded_runs/`](agent/recorded_runs/) holds the queries and verdicts
from two agents, Codex and Claude, run on 5 December 2026. With every layer
visible and no notes, each answered 1 of the 11 questions correctly. With only
the analytics layer, they answered 10 and 11. These are the runs shown in the
talk “Perfect SQL, Wrong Answers”. The folder's README says how they were made
and what to know before relying on them.

---

## Local development

```bash
dataform compile   # validates SQL structure and ref() resolution — no BigQuery connection needed
dataform test      # runs unit tests against BigQuery using mock input data — requires credentials
```

`dataform compile` is safe to run anywhere with no credentials, which is why CI compiles on every push rather than running the pipeline. Alongside it CI checks that the compiled `dim_date` covers the range the generator enforces, and runs `python generator/checks.py` over freshly generated data. `dataform test` requires a live BigQuery connection but executes against inline mock data, so no production tables are read or written.

---

## Project structure

```
.
├── workflow_settings.yaml.example  # Project config template: GCP project, location, vars
├── .env.example                # Environment variable reference
├── includes/
│   ├── calendar.js             # The calendar range dim_date materialises
│   ├── helpers.js              # Surrogate key utility
│   ├── house_rules.js          # Business rules: test accounts, fiscal year
│   └── analytics_docs.js       # Column descriptions for the analytics layer
├── definitions/
│   ├── sources/                # External tables over GCS Parquet (raw_input layer)
│   ├── raw/                    # Normalizing views (raw layer)
│   ├── seeds/                  # Static geography table (100 European cities)
│   ├── staging/                # Cleaned, typed, deduped models (staging layer)
│   ├── core/
│   │   ├── dim/                # Dimension tables (core layer)
│   │   └── fact/               # Fact table (core layer)
│   ├── analytics/              # Business rules applied, for questions (analytics layer)
│   ├── assertions/             # Custom data quality assertions (built-in dim assertions live in core/dim/)
│   └── tests/                  # Unit tests
├── agent/
│   ├── instructions.md         # Context for an agent querying the analytics layer
│   ├── evals.py                # Questions with known answers
│   ├── score.py                # Scores an agent's SQL against them
│   ├── wrong_answers_explained.sql  # Why the schema-only queries are wrong
│   └── recorded_runs/          # Saved queries and verdicts from two agents
└── generator/
    ├── generate.py             # Fake data generator (Faker + PyArrow)
    ├── checks.py               # Regression checks for the generated data
    └── requirements.txt
```
