# Qafila margin mart

> One mart that answers finance's five gross-margin questions for Qafila Trading at order-line grain, built from the
> ERP extracts, the supplier price API, the supplier change feed and the shipment events, and protected by a data
> contract on every supplier batch.

[Modern Data Engineering - SDAIA Academy](https://github.com/sdaiaacademy/data-engineering/)

**Author:** Waleed
**Engine and tools:** DuckDB (warehouse, SQL models and the second Iceberg engine), Polars (cleaning supplier prices),
PyIceberg with a SQLite catalog (the Iceberg table), `requests` (the API client), and the course's `contract_gate.py`
(ODCS checks compiled to SQL). I chose them because they all run in-process. The assessor needs no server, no cloud
account and no keys, and the whole pipeline runs in about 14 seconds. The models in `models/` keep their SQLMesh
`MODEL` headers so they can move to SQLMesh, but here they run as plain DuckDB SQL. The steps run in a plain Python
runner (`capstone/pipeline.py`), not Dagster.

## How to run

From the repository root, in this order:

```bash
uv sync
uv run python capstone/pipeline.py                      # fixed November batch: the mart is refreshed
uv run python capstone/pipeline.py --batch broken       # broken batch: the contract blocks, yesterday's mart stays
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild October only
```

Each run writes `artifacts/capstone/` (git ignores it): `qafila.duckdb`, the Iceberg warehouse, `analyst.duckdb` and
`run_report.json`. The supplier API is a local mock started by `qafila.py`, so no keys are needed. One exception to
"no downloads beyond the packages": DuckDB's `INSTALL iceberg` fetches the Iceberg extension the first time it runs
(see [Limitations](#limitations)).

## Results of the last run

From `evidence/run_report_fixed.json` (run `20261203T105848`, 39 of 39 tests passed, 13.8 s in all).

| Table | Rows |
|---|---|
| `mart.fct_order_line` (fact, order line) | 17,665 |
| `mart.dim_customer` (239 customers plus the unknown member) | 240 |
| `mart.dim_product` | 58 |
| `mart.dim_supplier` (type 2: 52 versions of 20 suppliers, 19 current) | 52 |
| `mart.margin_monthly` | 3 (2026-08 to 2026-10) |
| `raw.supplier_prices` (API versions plus the 37 versions of the November batch) | 164 |

| Test group | Tests | Result |
|---|---|---|
| Supplier API: the two 503s absorbed by retries | 1 | pass |
| Grain (fact, monthly mart) | 4 | pass |
| Keys (dimensions, price versions, cursor) | 5 | pass |
| Relationships (fact to each dimension) | 3 | pass |
| Supplier history (no overlaps, one current version) | 2 | pass |
| Cost and freight (freight once, supplier spellings, API = ERP prices) | 3 | pass |
| Reconciliation with finance (five questions plus the monthly mart) | 6 | pass |
| Iceberg (partitioning, two engines agree on two snapshots, equals finance) | 4 | pass |
| Governance (register, minimisation, analyst access) | 11 | pass |

| Step | Seconds |
|---|---|
| `land_raw` | 0.79 |
| `ingest_supplier_api` (includes two 503 retries and two 429 waits) | 3.34 |
| `ingest_supplier_changes` | 0.34 |
| `contract_gate` | 0.24 |
| `clean_supplier_prices` | 1.38 |
| `build_models` | 0.52 |
| `run_tests` | 1.74 |
| `write_iceberg` | 3.68 |
| `govern` | 1.76 |
| **Total** | **13.8** |

**Finance's five questions:** every group of every answer is matched. Totals over all groups:

| Question | Groups matched | My margin (SAR) | Finance's margin (SAR) | Total difference | Largest difference in one group |
|---|---|---|---|---|---|
| q1 margin by month | 3 / 3 | 15,206,774.12 | 15,206,774.02 | 0.10 | 0.09 |
| q2 by customer type and city | 13 / 13 | 15,206,774.12 | 15,206,774.02 | 0.10 | 0.03 |
| q3 by supplier country at order time | 5 / 5 | 15,206,774.12 | 15,206,774.02 | 0.10 | 0.10 |
| q4 by category and month | 18 / 18 | 15,206,774.12 | 15,206,774.02 | 0.10 | 0.07 |
| q5 by city after freight | 4 / 4 | 14,434,198.87 (after freight) | 14,434,198.77 | 0.10 | 0.04 |

The differences are rounding. The reference rounds each group to two decimals, and my fact rounds each line before
the groups are summed. My revenue is SAR 0.10 above finance's and my cost is identical.

Monthly margin, against the old report:

| Month | Old report | This mart | Finance |
|---|---|---|---|
| 2026-08 | 5,626,331.80 | 5,413,127.73 | 5,413,127.72 |
| 2026-09 | 5,159,605.41 | 4,807,938.45 | 4,807,938.45 |
| 2026-10 | 5,228,552.29 | 4,985,707.94 | 4,985,707.85 |

The old report overstated three months of margin by SAR 807,715.

## Model

- **Grain of the fact:** one row per line of a confirmed order, `(order_id, line_no)`. Cost has to be taken at this
  grain, because the supplier price depends on the product and the order date. Freight also has to be shared out
  here, because it belongs to a whole shipment. At order grain the mart could not answer q4 (category is a property
  of the line's product), and it could not cost a mixed order correctly. Two upstream problems are removed before the
  fact:
  - `stg.order_lines` keeps one copy of each line from the day the extract re-sent (18,630 raw lines become 18,403).
  - The fact keeps confirmed orders only, which drops 207 cancelled orders.
- **Dimensions:**
  - `dim_supplier` is **type 2**. A supplier's country can change, and q3 asks for the country *at the time of the
    order*. Each version runs from `valid_from` (inclusive) to `valid_to` (exclusive). Its key is
    `supplier_id@valid_from`. The fact joins the version that was valid at the order's `created_at`.
  - `dim_customer` and `dim_product` are type 1. Finance asks about the customer's current type and city, and
    product categories do not change in the data. `dim_customer` has an `Unknown` member for the 48 lines whose
    customer has been removed from the extract, so those lines keep their revenue.
- **Freight:** each shipment's `freight_sar` is shared across the lines of its order in proportion to line revenue.
  Each order therefore carries its freight once, however many lines it has. The test `freight counted once` checks
  that the fact's freight adds up to the shipments' freight within SAR 2 of rounding (both are SAR 772,575.25).
- **Cost:** each line joins `stg.prices` on product and `order_date BETWEEN valid_from AND valid_to`. An open
  `valid_to` becomes 9999-12-31. Cost is quantity in pieces times cost per piece in SAR, with cartons converted using
  `units_per_carton`.

## Ingestion and history

**Supplier price API** (`ingest_supplier_api`):
- **Key and cursor:** the key is `(price_id, updated_at)`, one row per price version, enforced by a primary key. The
  cursor is the largest `updated_at` loaded, stored in `raw._load_state`. Each run asks for `updated_since=<cursor>`
  and follows `next_cursor` through the pages.
- **Atomic writes:** the rows and the cursor are written in one transaction, so a failure never moves the cursor
  past rows that were not saved.
- **Re-runs:** a re-run adds nothing. The second run in the evidence (`run_report_broken.json`) fetched 0 rows and
  inserted 0. `INSERT OR IGNORE` covers any overlap at the cursor's boundary.
- **Throttling and failures:** a 429 waits for `Retry-After` and repeats the same request. A 5xx, a timeout or a
  dropped connection is retried up to 3 times with exponential backoff (0.2 s, 0.4 s, 0.8 s). A failed check is
  never retried.

**Supplier change feed** (`ingest_supplier_changes`):
- **Order:** changes are applied by log position (`lsn`), not by arrival order. The run found 3 duplicate deliveries
  and 1 late event (an `lsn` lower than one already seen for the same supplier).
- **Latest state:** the change with the highest `lsn` per supplier is `MERGE`d into a copy of the 1 August snapshot.
  An update replaces the row, a delete removes it, and a create inserts it. The result matches the 31 October snapshot
  exactly (0 rows differ).
- **History:** the snapshot plus each distinct `c`/`u` event form the versions. `lead()` closes each version at the
  next one. A delete closes the last version and opens none. The run reports 0 overlapping ranges, and a mart test
  checks this again.

**Cleaning** (`clean_supplier_prices`): each rule logs the rows it changed (`cleaning_rules` in the report):
- Arabic-Indic digits and a decimal comma are converted to ASCII (21 rows).
- Costs are converted to SAR at the course's fixed rates and from cartons to pieces, rounded once at the end.
- Supplier names are normalised: the company prefix, tatweel and whitespace are removed, and alef and taa marbuta
  forms are unified. Each name then maps to a `supplier_id`.

## Contract and tests

**Contract:** `contracts/supplier_prices.odcs.yaml` (ODCS v3.1.0, `qafila-supplier-prices` 1.0.0).
- **Owner:** procurement (data owner `ammar.basri`). The consumer is this mart.
- **Rules:** 15 checks:
  - each version unique
  - batch not empty
  - required columns present
  - `price_id` not null
  - `product_id` known in the product list
  - `cost` a positive number (Arabic-Indic digits and a decimal comma accepted)
  - `currency` in SAR, USD or AED
  - `unit` is carton or piece
- **On failure:** `contract_gate` first lands the batch in `raw.supplier_batch` as it arrived, then runs the checks.
  If any check fails, the batch stays in raw for the owner to inspect. It never enters `raw.supplier_prices`, and no
  step after the gate runs. If every check passes, its versions join `raw.supplier_prices` under the same key as the
  API load.

**Tests on the mart** (`TESTS` in `capstone/pipeline.py`). Each test is a query that returns the rows breaking a
rule, so zero rows is a pass.

| Test | Why |
|---|---|
| one row per `(order_id, line_no)` | the re-sent day must not double revenue |
| every line of a confirmed order, once / no cancelled line | the old report counted cancelled orders |
| `margin_monthly` one row per month | a backfill must replace a month, not append to it |
| dimension keys unique and not null | a duplicate key fans out the fact on a join |
| price versions unique / cursor equals the latest API version | incremental load is idempotent and the cursor is honest |
| fact to each dimension | no line drops out of a join; the unknown customer is included |
| supplier history: no overlaps, one current version | a line must match exactly one supplier version |
| freight counted once | the old report joined freight at the wrong grain |
| supplier spellings map to the product's supplier | name cleaning must not attach a price to the wrong supplier |
| cleaned API prices equal the ERP price list within one halala | the cleaning rules reproduce the system of record |
| five finance answers within SAR 5 per group, monthly mart equals finance | the purpose of the mart |

## Orchestration and recovery

The runner in `capstone/pipeline.py` times every step and records it in the report. A contract failure returns
`False` from the gate, and `main` then skips every later step.

**Broken batch** (`evidence/run_log_broken.txt`, `evidence/run_report_broken.json`):

```
contract_gate          done in 0.34 s
contract failed: ['cost_present', 'cost_positive_number'] - the mart is not refreshed
```

- **Caught:** the November batch arrived without a `cost` column.
- **Not refreshed:** cleaning, models, tests, Iceberg and governance did not run.
- **Kept:** the mart stayed as the previous run left it. `mart_kept` records 3 months with a total margin of
  SAR 15,206,774.12, the same as the fixed run.

**Backfill after the fix** (`evidence/run_log_backfill.txt`, `evidence/run_report_backfill.json`):
- **What runs:** `--backfill 2026-10` rebuilds the staging, dimensions and fact as usual, then rewrites only October
  of `mart.margin_monthly`. It deletes and re-inserts that month in one transaction.
- **How it is checked:** every month row records the run that built it in `built_by`. After the backfill:
  - 2026-08 and 2026-09 still carry `20261203T105848`, the fixed run.
  - 2026-10 carries `20261203T105908`, the backfill run.
- **Result:** 39 of 39 tests passed.

## Table format

The mart (the fact joined with its dimensions' attributes) is written as the Iceberg table `mart.margin_lines` in
`artifacts/capstone/iceberg/`.

- **Partitioning:** hidden partitioning `month(order_date)` as `order_month`. Queries filter on `order_date` and still
  prune. Each month has its own data file (3 files on the first load).
- **Schema and spec:** the table is created unpartitioned. The partition field is then added with `update_spec()`,
  so it is a partition-spec change (spec 0 to spec 1). I made no column change (see Limitations). Decimal columns are
  cast to `float64` before writing.
- **Snapshots:** the first load appends one month at a time, as the months closed, which gives three snapshots. Later
  runs `overwrite`, which adds new snapshots and keeps the earlier ones readable. After the backfill there are 5.
- **Second engine:** DuckDB's `iceberg` extension reads the table with `iceberg_scan` on the metadata file. Two tests
  check that PyIceberg and DuckDB return identical monthly sums, on the current snapshot and on the first one.
- **Time travel:** `iceberg_scan('<metadata>', snapshot_from_id = <first snapshot>)` returns only 2026-08, the state
  after the first month was appended. The current snapshot returns all three months, equal to finance's monthly
  margin.

## Governance

The register is `governance/classification_register.csv`. I wrote it myself under the four levels of the national
Data Classification Policy (Top Secret, Secret, Restricted, Public).

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| customers.customer_id | Restricted | no | opens every transaction of one customer | yes |
| customers.name | Public | no | trading name on the shop or hotel sign | yes |
| customers.customer_type | Public | no | business category, finance q2 | yes |
| customers.city | Public | no | finance q2 and q5 | yes |
| customers.contact_name | Restricted | yes | a natural person's name | initials only |
| customers.mobile | Restricted | yes | a natural person's phone | `+966` + stars + last 2 digits |
| customers.email | Restricted | yes | a natural person's e-mail | `***@domain` |
| customers.cr_number | Restricted | no | tied to the customer's credit file | no |
| customers.credit_limit_sar | Restricted | no | financial standing with Qafila | no |
| customers.created_at | Restricted | no | internal account history | no |
| suppliers.supplier_id | Restricted | no | opens a supplier's quotations | yes |
| suppliers.name_en / name_ar | Public | no | company names | yes |
| suppliers.country | Public | no | public knowledge, finance q3 | yes |
| suppliers.currency | Public | no | invoicing currency | yes |
| suppliers.payment_terms_days | Restricted | no | negotiated contract term | no |
| suppliers.contact_name | Restricted | yes | a natural person's name | initials only |
| suppliers.contact_email | Public | no | a shared role mailbox (sales@, accounts@) | yes |
| suppliers.iban | Restricted | no | bank account number | country code + stars + last 4 |
| suppliers.contract_ref | Restricted | no | identifies a supplier contract | no |

- **Minimisation:** the mart needs only the customer's id, type and city (`mart.dim_customer_min`). A test checks
  that no field marked personal reaches it.
- **Masking:** the analyst role gets its own database file, `analyst.duckdb`, opened read-only. It holds masked
  `customers` and `suppliers` and a `margin_lines` table without personal fields. It stands in for a schema with
  GRANTs in a shared warehouse.
- **Access tests**, on the analyst's connection:
  - the raw customer and supplier tables cannot be read
  - no full mobile number, personal e-mail address or IBAN appears in any value
  - margin by city can still be answered, and question 5 still matches finance after masking

## Evidence

- `evidence/run_report_fixed.json` and `evidence/run_log_fixed.txt`: the fixed batch, 39 of 39 tests.
- `evidence/run_report_broken.json` and `evidence/run_log_broken.txt`: the blocked batch and the mart that stayed in
  place.
- `evidence/run_report_backfill.json` and `evidence/run_log_backfill.txt`: the October backfill and `built_by` before
  and after.
- The commit history, one commit per step of the brief.

## AI assistance

This project was built with AI-assisted development using Claude (Anthropic). I directed the work, reviewed the code
and ran the pipeline myself. Every transformation passes the tests above, and I am answerable for every decision and
number in this README.

## Limitations

- **The fact costs lines from the ERP price list** (`stg.prices`). The cleaned API prices
  (`stg.supplier_prices_clean`) are proven equal to it within one halala, but they do not feed the fact. The gated
  November batch therefore protects the price history and the clean table, not yet the Aug–Oct cost. In production
  the fact should read the cleaned API history directly.
- **No column schema change on the Iceberg table.** The only evolution is the partition spec added after creation.
  Decimals are stored as `float64`, which is fine for sums to the halala at this volume but not exact.
- **Every run overwrites the whole Iceberg table**, including a backfill run. Production would use a partition
  overwrite of the backfilled month only.
- **The analyst role is a separate DuckDB file**, not GRANTs or masking policies in a shared warehouse.
- **Orchestration is a plain Python runner** with retries on the API only. There are no schedules, sensors or alerts.
  Production would use Dagster assets with a retry policy, month partitions and the contract as a blocking asset
  check.
- **DuckDB downloads the `iceberg` extension** on first use. An offline machine needs it pre-installed.
- **The register's "purpose in mart" column says some customer fields are "dropped"** (name, contact_name, mobile,
  email), but the analyst's `customers` table keeps the name and masked forms of the other three. The register and
  `govern()` should be brought into line.
- **The supplier dimension joins on the order's `created_at`**, while prices join on `order_date`. q3 reconciles with
  finance, but I have not checked whether the two dates ever pick different versions. The rule should use one date
  for both.
