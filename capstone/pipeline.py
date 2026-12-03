"""Qafila margin mart, end to end: your capstone pipeline.

    cd labs
    uv run python capstone/pipeline.py                  # the whole pipeline, November batch fixed
    uv run python capstone/pipeline.py --batch broken   # the contract must block: the mart is not refreshed
    uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month only

Each step below names the lab whose code it reuses. Replace each NotImplementedError with your own code; the
steps you have not built yet are reported, not fatal, so you can run the file at any point. The run writes
labs/artifacts/capstone/run_report.json (row counts, test results and run time per step): commit a copy of it as
evidence. The brief and the rubric are in capstone/README.md.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

import requests

LABS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LABS))

import qafila as Q  # noqa: E402
import contract_gate as G  # noqa: E402

OUT = Q.ARTIFACTS / "capstone"
DB = OUT / "qafila.duckdb"
REPORT: dict = {"steps": [], "row_counts": {}, "tests": {}}


def step(fn):
    """Run a step, time it, and record it in the report; a step not built yet is reported, not fatal."""
    def run(*args, **kwargs):
        t = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            status = "done"
        except NotImplementedError as e:
            result, status = None, f"not built yet ({e})"
        REPORT["steps"].append({"step": fn.__name__, "status": status, "seconds": round(time.perf_counter() - t, 2)})
        print(f"{fn.__name__:22s} {status} in {REPORT['steps'][-1]['seconds']} s")
        return result
    return run


@step
def land_raw():
    """Raw layer: the nightly extracts as they arrived (supplied)."""
    OUT.mkdir(parents=True, exist_ok=True)
    con = Q.warehouse(DB, history=False)
    con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products")
    con.close()


PRICE_COLS = ["price_id", "product_id", "supplier_name", "cost", "currency", "unit", "valid_from", "updated_at", "incoterm"]


MAX_RETRIES, RETRY_DELAY = 3, 0.2   # the retry policy of Lab 3.4: transient failures only, never a failed check


def get_with_retries(url: str, params: dict) -> tuple[requests.Response, int]:
    """One request, retried on what can succeed on a second try: a timeout, a dropped connection, a 5xx."""
    for attempt in range(MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=10)
            if resp.status_code < 500:
                return resp, attempt
            error: Exception = requests.HTTPError(f"{resp.status_code} from {url}")
        except (requests.ConnectionError, requests.Timeout) as e:
            error = e
        if attempt == MAX_RETRIES:
            raise error
        time.sleep(RETRY_DELAY * 2 ** attempt)
    raise AssertionError("unreachable")


def fetch_since(base_url: str, since: str = "") -> tuple[list[dict], int, int]:
    """Follow every page from `updated_since`; on a 429 wait Retry-After and repeat the same request (Lab 2.1),
    on a transient failure retry it (Lab 3.4). Returns the records, the 429s met and the retries made."""
    records, throttled, retries, params = [], 0, 0, {"updated_since": since}
    while True:
        resp, retried = get_with_retries(f"{base_url}/prices", params)
        retries += retried
        if resp.status_code == 429:
            throttled += 1
            time.sleep(float(resp.headers.get("Retry-After", "1")))
            continue
        resp.raise_for_status()
        page = resp.json()
        records += page["data"]
        if not page["next_cursor"]:
            return records, throttled, retries
        params = {"cursor": page["next_cursor"]}


@step
def ingest_supplier_api() -> int:
    """Incremental, idempotent load of the supplier price API: a key per version and a stored cursor (Lab 2.1)."""
    api = Q.SupplierAPI(release=2, fail_first=2)  # the API as it stood on 31 October; its first two requests answer 503
    con = Q.connect(DB)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute("""CREATE TABLE IF NOT EXISTS raw.supplier_prices (
            price_id VARCHAR, product_id VARCHAR, supplier_name VARCHAR, cost VARCHAR, currency VARCHAR, unit VARCHAR,
            valid_from DATE, updated_at TIMESTAMPTZ, incoterm VARCHAR, loaded_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (price_id, updated_at))""")
        con.execute("CREATE TABLE IF NOT EXISTS raw._load_state (source VARCHAR PRIMARY KEY, cursor VARCHAR, updated TIMESTAMPTZ)")

        row = con.execute("SELECT cursor FROM raw._load_state WHERE source = 'supplier_prices'").fetchall()
        new, throttled, retries = fetch_since(api.url, row[0][0] if row else "")
        before = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0]
        if new:
            con.execute("BEGIN TRANSACTION")  # rows and cursor change together, or neither does
            try:
                con.executemany(f"INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(PRICE_COLS)}) "
                                f"VALUES ({', '.join('?' * len(PRICE_COLS))})",
                                [[r.get(c) for c in PRICE_COLS] for r in new])
                con.execute("INSERT OR REPLACE INTO raw._load_state VALUES ('supplier_prices', ?, now())",
                            [max(r["updated_at"] for r in new)])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
        inserted = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0] - before
    finally:
        con.close()
        api.stop()
    REPORT["supplier_api"] = {"fetched": len(new), "inserted": inserted, "throttled": throttled, "retries": retries,
                              "requests": api.requests}
    REPORT["tests"]["API: the two 503s were absorbed by retries"] = retries == 2
    return inserted


SUPPLIER_COLS = ["supplier_id", "name_en", "name_ar", "country", "currency", "payment_terms_days", "contact_name",
                 "contact_email", "iban", "contract_ref"]


@step
def ingest_supplier_changes() -> int:
    """Apply the change feed by log position and keep supplier history as a type 2 table (Lab 2.3)."""
    s = Q.posix(Q.RAW / "suppliers")
    cols = ", ".join(SUPPLIER_COLS)
    with Q.connect(DB) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(f"CREATE OR REPLACE TABLE raw.supplier_snapshot AS SELECT * FROM read_csv('{s}/suppliers_2026-08-01.csv')")
        # the feed as delivered: arrival order, the source's log position (lsn) and the commit time
        con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_feed AS
            SELECT row_number() OVER () AS arrival, op, before, after,
                   source.lsn AS lsn, make_timestamptz(source.ts_ms * 1000) AS changed_at
            FROM read_json('{s}/supplier_changes.jsonl', format = 'newline_delimited')""")
        dupes = con.execute("SELECT count(*) - count(DISTINCT lsn) FROM raw.supplier_feed").fetchall()[0][0]
        late = con.execute("""
            WITH f AS (SELECT DISTINCT ON (lsn) * FROM raw.supplier_feed ORDER BY lsn, arrival)
            SELECT count(*) FROM (
              SELECT lsn < max(lsn) OVER (PARTITION BY coalesce(after.supplier_id, before.supplier_id) ORDER BY arrival
                                          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS is_late
              FROM f) WHERE is_late""").fetchall()[0][0]

        # latest state: the change with the highest lsn per supplier, merged into a copy of the snapshot
        con.execute("CREATE OR REPLACE TABLE raw.suppliers AS SELECT * FROM raw.supplier_snapshot")
        con.execute("""CREATE OR REPLACE TEMP TABLE latest AS
            SELECT op, coalesce(after.supplier_id, before.supplier_id) AS sid, after.*
            FROM raw.supplier_feed
            QUALIFY row_number() OVER (PARTITION BY coalesce(after.supplier_id, before.supplier_id) ORDER BY lsn DESC) = 1""")
        con.execute(f"""
            MERGE INTO raw.suppliers AS t USING latest AS s ON t.supplier_id = s.sid
            WHEN MATCHED AND s.op = 'd' THEN DELETE
            WHEN MATCHED THEN UPDATE SET {', '.join(f'{c} = s.{c}' for c in SUPPLIER_COLS[1:])}
            WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT ({cols}) VALUES ({', '.join('s.' + c for c in SUPPLIER_COLS)})""")
        truth = f"read_csv('{s}/suppliers_2026-10-31.csv')"
        unreconciled = con.execute(f"""SELECT count(*) FROM (
            (SELECT * FROM raw.suppliers EXCEPT SELECT * FROM {truth})
            UNION ALL (SELECT * FROM {truth} EXCEPT SELECT * FROM raw.suppliers))""").fetchall()[0][0]

        # type 2 history: one row per version, valid_from inclusive, valid_to exclusive (NULL = current);
        # a delete ends the last version and starts none. The models read it as raw.supplier_history.
        con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_history AS
            WITH versions AS (
              SELECT {cols}, TIMESTAMPTZ '2026-08-01 00:00:00+03' AS valid_from, 0 AS lsn, false AS is_delete
              FROM raw.supplier_snapshot
              UNION ALL
              SELECT DISTINCT ON (lsn) {', '.join('after.' + c for c in SUPPLIER_COLS)}, changed_at, lsn, false
              FROM raw.supplier_feed WHERE op IN ('c', 'u')
              UNION ALL
              SELECT DISTINCT ON (lsn) before.supplier_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, changed_at, lsn, true
              FROM raw.supplier_feed WHERE op = 'd'),
            ranged AS (
              SELECT *, lead(valid_from) OVER (PARTITION BY supplier_id ORDER BY lsn) AS valid_to FROM versions)
            SELECT {cols}, valid_from, valid_to FROM ranged WHERE NOT is_delete ORDER BY supplier_id, valid_from""")
        versions, current = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE valid_to IS NULL) FROM raw.supplier_history").fetchall()[0]
        overlaps = con.execute("""SELECT count(*) FROM raw.supplier_history a JOIN raw.supplier_history b USING (supplier_id)
            WHERE a.valid_from < b.valid_from
              AND coalesce(a.valid_to, TIMESTAMPTZ '9999-12-31 00:00:00+00') > b.valid_from""").fetchall()[0][0]
    REPORT["supplier_changes"] = {"duplicate_deliveries": dupes, "late_events": late, "versions": versions,
                                  "current": current, "overlapping_ranges": overlaps, "rows_not_reconciled": unreconciled}
    return versions


CONTRACT = LABS / "contracts" / "supplier_prices.odcs.yaml"


def mart_fingerprint(con) -> dict | None:
    """What finance reads: the monthly margin, summarised; None before the first refresh."""
    if not con.execute("SELECT count(*) FROM information_schema.tables "
                       "WHERE table_schema = 'mart' AND table_name = 'margin_monthly'").fetchall()[0][0]:
        return None
    rows, margin = con.execute("SELECT count(*), round(sum(margin), 2) FROM mart.margin_monthly").fetchall()[0]
    return {"months": rows, "total_margin": float(margin or 0)}


@step
def contract_gate(batch_file: str) -> bool:
    """Land the November batch and run the ODCS contract; True when the refresh may go on (Lab 3.3)."""
    contract = G.load(CONTRACT)
    with Q.connect(DB) as con:
        # the batch is landed in raw as it arrived, whatever happens next
        con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_batch AS
            SELECT * FROM read_json('{Q.posix(Q.RAW / 'supplier_api' / batch_file)}', format = 'newline_delimited')""")
        results = G.run(con, contract, "raw.supplier_batch")
        failed = [r["id"] for r in results if not r["passed"]]
        REPORT["contract"] = {"contract": contract["id"], "version": contract["version"], "batch": batch_file,
                              "checks": [{k: r[k] for k in ("id", "value", "passed", "error")} for r in results]}
        REPORT["contract_failed_checks"] = failed
        if failed:
            # blocked: the batch stays in raw for the owner to inspect, nothing downstream is refreshed
            REPORT["mart_kept"] = mart_fingerprint(con)
            return False
        # passed: the batch's versions join the price history under the same key as the API load
        before = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0]
        con.execute(f"""INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(PRICE_COLS)})
                        SELECT {', '.join(PRICE_COLS)} FROM raw.supplier_batch""")
        REPORT["contract"]["versions_added"] = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0] - before
    return True


AR_DIGITS, EN_DIGITS = "٠١٢٣٤٥٦٧٨٩٫", "0123456789."


def normalise(e):
    """One spelling per supplier name: trim, drop the company prefix and tatweel, unify alef and taa marbuta (Lab 2.4)."""
    return (e.str.strip_chars()
             .str.replace(r"^(شركة|مؤسسة)\s+", "")
             .str.replace_all("ـ", "", literal=True)
             .str.replace_all(r"[أإآ]", "ا")
             .str.replace_all("ة", "ه", literal=True)
             .str.replace_all(r"\s+", " "))


@step
def clean_supplier_prices() -> int:
    """Costs to SAR per piece and supplier names to ids, each rule logged with the rows it changed (Lab 2.4)."""
    import polars as pl

    log: list[dict] = []

    def apply(df, rules):
        for name, column, expr in rules:
            before = df[column] if column in df.columns else None
            df = df.with_columns(expr.alias(column))
            changed = len(df) if before is None else int((df[column].cast(pl.String) != before.cast(pl.String)).fill_null(True).sum())
            log.append({"rule": name, "column": column, "rows_changed": changed})
        return df

    with Q.connect(DB) as con:
        # the latest version of each price, from the API load and any batch the contract let through
        raw = con.sql("""SELECT price_id, product_id, supplier_name, cost, currency, unit,
                                CAST(valid_from AS VARCHAR) AS valid_from, updated_at
                         FROM raw.supplier_prices
                         QUALIFY row_number() OVER (PARTITION BY price_id ORDER BY updated_at DESC) = 1""").pl()
        products = con.sql("SELECT product_id, CAST(units_per_carton AS INTEGER) AS units_per_carton, "
                           "supplier_id AS product_supplier FROM raw.products").pl()
        suppliers = con.sql("SELECT supplier_id, name_ar FROM raw.supplier_snapshot "
                            "UNION SELECT supplier_id, name_ar FROM raw.suppliers").pl()

        df = apply(raw.with_columns(pl.col("cost").alias("cost_text")), [
            ("digits", "cost_text", pl.col("cost").str.strip_chars()
                .str.replace_many(dict(zip(AR_DIGITS, EN_DIGITS))).str.replace(",", ".", literal=True)),
            ("to_sar", "cost_sar", pl.col("cost_text").cast(pl.Float64)
                * pl.col("currency").replace_strict(Q.RATES, return_dtype=pl.Float64)),
        ])
        df = df.join(products, on="product_id", how="left")
        df = apply(df, [("per_piece", "cost_piece_sar",   # rounded once, at the end
                         (pl.when(pl.col("unit") == "carton").then(pl.col("cost_sar") / pl.col("units_per_carton"))
                          .otherwise(pl.col("cost_sar"))).round(2))])
        names = suppliers.select(normalise(pl.col("name_ar")).alias("name_key"), "supplier_id").unique("name_key")
        df = apply(df, [("name_key", "name_key", normalise(pl.col("supplier_name")))])
        df = df.join(names, on="name_key", how="left")
        log.append({"rule": "supplier_id", "column": "supplier_id", "rows_changed": int(df["supplier_id"].is_not_null().sum())})

        clean = df.select("price_id", "product_id", "supplier_id", "product_supplier", "supplier_name", "valid_from",
                          "cost_piece_sar", "updated_at")
        con.execute("CREATE SCHEMA IF NOT EXISTS stg")
        con.execute("CREATE OR REPLACE TABLE stg.supplier_prices_clean AS SELECT * EXCLUDE (valid_from), "
                    "CAST(valid_from AS DATE) AS valid_from FROM clean")
    REPORT["cleaning_rules"] = log
    return len(clean)


RUN_ID = time.strftime("%Y%m%dT%H%M%S")


def write_margin_months(con, months: list[str] | None = None) -> list[str]:
    """The monthly margin is partitioned by month: delete the months, insert them again, stamp them with the run."""
    _, body = Q.model_sql("margin_monthly")
    con.execute(f"CREATE OR REPLACE TEMP TABLE margin_new AS {body}")
    con.execute("""CREATE TABLE IF NOT EXISTS mart.margin_monthly AS
                   SELECT *, CAST(NULL AS VARCHAR) AS built_by, CAST(NULL AS TIMESTAMPTZ) AS built_at FROM margin_new WHERE false""")
    months = months or [r[0] for r in con.execute("SELECT month FROM margin_new ORDER BY 1").fetchall()]
    con.execute("BEGIN TRANSACTION")
    con.execute("DELETE FROM mart.margin_monthly WHERE list_contains(?, month)", [months])
    con.execute("INSERT INTO mart.margin_monthly SELECT *, ?, now() FROM margin_new WHERE list_contains(?, month)", [RUN_ID, months])
    con.execute("COMMIT")
    return months


@step
def build_models(all_months: bool = True) -> dict:
    """Staging, dimensions, the fact at order-line grain and the monthly mart (Labs 3.1 and 3.2)."""
    with Q.connect(DB) as con:
        # the models of models/ in their order, as plain DuckDB (SQLMesh's MODEL header is read and skipped)
        built = Q.build_models(con, names=[m for m in Q.MODEL_ORDER if m != "margin_monthly"])
        exists = con.execute("SELECT count(*) FROM information_schema.tables "
                             "WHERE table_schema = 'mart' AND table_name = 'margin_monthly'").fetchall()[0][0]
        # a backfill run leaves the monthly mart to backfill(); a first run has no months yet, so it writes them all
        months = write_margin_months(con) if all_months or not exists else []
        counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in built + ["mart.margin_monthly"]}
    REPORT["models"] = {"built": built + ["mart.margin_monthly"], "months_written": months}
    return counts


@step
def backfill(month: str) -> int:
    """After a fix, rebuild one month of the monthly mart and leave the other months as they were (Lab 3.4)."""
    with Q.connect(DB) as con:
        before = dict(con.execute("SELECT month, built_by FROM mart.margin_monthly").fetchall())
        write_margin_months(con, [month])
        after = dict(con.execute("SELECT month, built_by FROM mart.margin_monthly").fetchall())
    REPORT["backfill"] = {"month": month, "run_id": RUN_ID, "built_by_before": before, "built_by_after": after}
    return sum(1 for m in after if after[m] != before.get(m))


STAR = """FROM mart.fct_order_line f JOIN mart.dim_customer c USING (customer_id) JOIN mart.dim_product p USING (product_id)
          LEFT JOIN mart.dim_supplier s USING (supplier_key)"""
M = "round(sum(revenue), 2) AS revenue, round(sum(cost), 2) AS cost, round(sum(revenue) - sum(cost), 2) AS margin"
QUESTIONS = {   # finance's five questions, answered from the star only (never from staging)
    "q1_monthly": f"SELECT strftime(order_date, '%Y-%m') AS month, {M} {STAR} GROUP BY 1 ORDER BY 1",
    "q2_type_city": f"SELECT customer_type, city, {M} {STAR} GROUP BY 1, 2 ORDER BY 1, 2",
    "q3_country_at_order": f"SELECT coalesce(s.country, 'Unknown') AS country, {M} {STAR} GROUP BY 1 ORDER BY 1",
    "q4_category_month": f"SELECT category, strftime(order_date, '%Y-%m') AS month, {M} {STAR} GROUP BY 1, 2 ORDER BY 1, 2",
    "q5_city_after_freight": f"""SELECT city, {M}, round(sum(freight), 2) AS freight,
                                 round(sum(revenue) - sum(cost) - sum(freight), 2) AS margin_after_freight {STAR} GROUP BY 1 ORDER BY 1""",
}
MEASURES = ("revenue", "cost", "margin", "margin_pct", "freight", "margin_after_freight")

# A test is a query that returns the rows breaking a rule: zero rows is a pass.
TESTS = {
    # grain
    "fct_order_line: one row per (order_id, line_no)":
        "SELECT order_id, line_no FROM mart.fct_order_line GROUP BY ALL HAVING count(*) > 1",
    "fct_order_line: every line of a confirmed order, once": """
        SELECT 1 WHERE (SELECT count(*) FROM mart.fct_order_line) <>
              (SELECT count(*) FROM stg.order_lines l JOIN stg.orders o ON o.order_id = l.order_id AND o.status = 'confirmed')""",
    "fct_order_line: no cancelled or re-sent line":
        "SELECT * FROM mart.fct_order_line f JOIN stg.orders o USING (order_id) WHERE o.status <> 'confirmed'",
    "margin_monthly: one row per month": "SELECT month FROM mart.margin_monthly GROUP BY 1 HAVING count(*) > 1",
    # keys
    "dim_customer: customer_id unique and not null":
        "SELECT customer_id FROM mart.dim_customer GROUP BY 1 HAVING count(*) > 1 OR customer_id IS NULL",
    "dim_product: product_id unique and not null":
        "SELECT product_id FROM mart.dim_product GROUP BY 1 HAVING count(*) > 1 OR product_id IS NULL",
    "dim_supplier: supplier_key unique and not null":
        "SELECT supplier_key FROM mart.dim_supplier GROUP BY 1 HAVING count(*) > 1 OR supplier_key IS NULL",
    "raw.supplier_prices: one row per version (price_id, updated_at)":
        "SELECT price_id, updated_at FROM raw.supplier_prices GROUP BY ALL HAVING count(*) > 1",
    "raw._load_state: the cursor is the latest version loaded from the API": """
        SELECT 1 FROM raw._load_state WHERE source = 'supplier_prices' AND CAST(cursor AS TIMESTAMPTZ) <>
              (SELECT max(updated_at) FROM raw.supplier_prices WHERE updated_at < TIMESTAMPTZ '2026-11-01 00:00:00+03')""",
    # relationships
    "fct -> dim_customer (the unknown member included)":
        "SELECT * FROM mart.fct_order_line WHERE customer_id NOT IN (SELECT customer_id FROM mart.dim_customer)",
    "fct -> dim_product": "SELECT * FROM mart.fct_order_line WHERE product_id NOT IN (SELECT product_id FROM mart.dim_product)",
    "fct -> dim_supplier (the version valid when the order was created)":
        "SELECT * FROM mart.fct_order_line WHERE supplier_key IS NULL OR supplier_key NOT IN (SELECT supplier_key FROM mart.dim_supplier)",
    # history
    "supplier history: no overlapping ranges": """
        SELECT * FROM mart.dim_supplier a JOIN mart.dim_supplier b USING (supplier_id)
        WHERE a.valid_from < b.valid_from AND a.valid_to > b.valid_from""",
    "supplier history: one current version per supplier of the source": """
        SELECT supplier_id FROM raw.suppliers WHERE supplier_id NOT IN
              (SELECT supplier_id FROM raw.supplier_history WHERE valid_to IS NULL)
        UNION ALL SELECT supplier_id FROM raw.supplier_history WHERE valid_to IS NULL GROUP BY 1 HAVING count(*) > 1""",
    # cost and freight
    "freight counted once": """
        SELECT 1 WHERE abs((SELECT sum(freight) FROM mart.fct_order_line) - (SELECT sum(freight_sar) FROM stg.shipments)) >= 2""",
    "every supplier spelling maps to the product's supplier":
        "SELECT * FROM stg.supplier_prices_clean WHERE supplier_id IS NULL OR supplier_id <> product_supplier",
    "cleaned API prices equal the ERP price list within one halala": """
        SELECT * FROM stg.supplier_prices_clean a FULL JOIN stg.prices e USING (product_id, valid_from)
        WHERE a.cost_piece_sar IS NULL OR e.cost_piece_sar IS NULL OR abs(a.cost_piece_sar - e.cost_piece_sar) > 0.011""",
}


@step
def run_tests() -> dict:
    """Grain, keys, relationships and the reconciliation with finance's five answers (Lab 3.1)."""
    import pandas as pd

    failing: dict[str, int] = {}
    with Q.connect(DB) as con:
        for name, sql in TESTS.items():
            failing[name] = con.execute(f"SELECT count(*) FROM ({sql})").fetchall()[0][0]
            REPORT["tests"][name] = failing[name] == 0
        # reconciliation: each of finance's answers, group by group, within a few riyals of rounding
        reconciliation = {}
        for q, rows in Q.reference("finance_answers").items():
            ref = pd.DataFrame(rows)
            mine = con.sql(QUESTIONS[q]).df()
            keys = [c for c in ref.columns if c not in MEASURES]
            m = ref.merge(mine, on=keys, suffixes=("_ref", ""), how="outer")
            worst = max(float((m[f"{v}_ref"] - m[v].astype(float)).abs().max()) for v in ("revenue", "cost", "margin"))
            matched = int(m["revenue"].notna().sum()) if len(m) == len(ref) else -1
            reconciliation[q] = {"groups": len(ref), "matched": matched, "largest_difference_sar": round(worst, 2)}
            REPORT["tests"][f"finance {q}: every group matches within 5 SAR"] = matched == len(ref) and worst < 5
        ref = {r["month"]: r["margin"] for r in Q.reference("finance_answers")["q1_monthly"]}
        months = dict(con.execute("SELECT month, margin FROM mart.margin_monthly").fetchall())
        REPORT["tests"]["margin_monthly equals finance's monthly margin"] = (
            set(months) == set(ref) and all(abs(float(months[k]) - ref[k]) < 1 for k in ref))
    REPORT["test_failing_rows"] = failing
    REPORT["reconciliation"] = reconciliation
    return REPORT["tests"]


ICEBERG = OUT / "iceberg"


def duckdb_metadata_path(location: str) -> str:
    """A plain path for DuckDB's iceberg_scan (on Windows, no slash before the drive letter)."""
    path = location.split("://", 1)[-1]
    return path[1:] if len(path) > 2 and path[0] == "/" and path[2] == ":" else path


@step
def write_iceberg() -> int:
    """The mart as an Iceberg table partitioned by month of the order date (Lab 4.1)."""
    import duckdb
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.transforms import MonthTransform

    with Q.connect(DB) as con:
        mart = Q.mart_table(con)   # the fact at order-line grain with its dimensions' attributes
    mart = mart.cast(pa.schema([pa.field(f.name, pa.float64() if pa.types.is_decimal(f.type) else f.type) for f in mart.schema]))

    ICEBERG.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("qafila", uri=f"sqlite:///{Q.posix(ICEBERG)}/catalog.db", warehouse=Q.posix(ICEBERG))
    catalog.create_namespace_if_not_exists("mart")
    try:
        table = catalog.load_table("mart.margin_lines")
        table.overwrite(mart)          # a later run: one new snapshot, the earlier ones stay readable
    except NoSuchTableError:
        table = catalog.create_table("mart.margin_lines", schema=mart.schema)
        with table.update_spec() as spec:   # hidden partition: queries filter on order_date and still prune
            spec.add_field("order_date", MonthTransform(), "order_month")
        months = sorted(set(mart["month"].to_pylist()))
        for m in months:                    # the first load, month by month as the months closed: one snapshot each
            table.append(mart.filter(pa.compute.equal(mart["month"], m)))
    table = catalog.load_table("mart.margin_lines")
    snapshots = table.inspect.snapshots().to_pandas()
    first, current = int(snapshots.snapshot_id.iloc[0]), table.current_snapshot().snapshot_id

    # read it back from a second engine (DuckDB's iceberg extension), the current and the first snapshot
    sql = "SELECT month, round(sum(revenue), 2), round(sum(cost), 2), round(sum(margin), 2) FROM {} GROUP BY 1 ORDER BY 1"
    duck = duckdb.connect()
    duck.execute("INSTALL iceberg")
    duck.execute("LOAD iceberg")
    meta = duckdb_metadata_path(table.metadata_location)
    by_engine = {}
    for name, sid in (("current", current), ("first", first)):
        t = table.scan(snapshot_id=sid).to_arrow()  # noqa: F841 - read by DuckDB below
        by_engine[name] = {"pyiceberg": duck.sql(sql.format("t")).fetchall(),
                           "duckdb": duck.execute(sql.format(f"iceberg_scan('{meta}', snapshot_from_id = {sid})")).fetchall()}
    rows_duckdb = duck.execute(f"SELECT count(*) FROM iceberg_scan('{meta}')").fetchall()[0][0]
    duck.close()

    files = table.inspect.files().to_pandas()
    ref = {r["month"]: r["margin"] for r in Q.reference("finance_answers")["q1_monthly"]}
    REPORT["iceberg"] = {
        "table": "mart.margin_lines", "partition_spec": str(table.spec()), "snapshots": len(snapshots),
        "first_snapshot": first, "current_snapshot": current, "data_files": len(files), "rows": rows_duckdb,
        "months_in_first_snapshot": [r[0] for r in by_engine["first"]["duckdb"]],
        "margin_by_month_current": [[r[0], float(r[3])] for r in by_engine["current"]["duckdb"]],
    }
    REPORT["tests"]["iceberg: partitioned by month(order_date), one file or more per month"] = (
        "month" in str(table.spec()) and len(files) >= len(ref))
    REPORT["tests"]["iceberg: PyIceberg and DuckDB agree on the current snapshot"] = (
        by_engine["current"]["pyiceberg"] == by_engine["current"]["duckdb"])
    REPORT["tests"]["iceberg: PyIceberg and DuckDB agree on the first snapshot"] = (
        by_engine["first"]["pyiceberg"] == by_engine["first"]["duckdb"] and len(by_engine["first"]["duckdb"]) >= 1)
    REPORT["tests"]["iceberg: the current snapshot equals finance's monthly margin"] = (
        len(by_engine["current"]["duckdb"]) == len(ref)
        and all(abs(float(m) - ref[mo]) < 1 for mo, _, _, m in by_engine["current"]["duckdb"]))
    return rows_duckdb


REGISTER = LABS / "governance" / "classification_register.csv"
LEVELS = ["Top Secret", "Secret", "Restricted", "Public"]   # the national Data Classification Policy's four levels
ANALYST_DB = OUT / "analyst.duckdb"
PHONE = re.compile(r"\+9665\d{8}")
EMAIL = re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+")
IBAN = re.compile(r"\b[A-Z]{2}\d{20,30}\b")
ROLE_MAILBOX = re.compile(r"^(sales|accounts\d*|info|orders)@")   # an organisation's shared address, not a person


def all_values(c) -> list[str]:
    out = []
    for s, t in c.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall():
        for row in c.execute(f"SELECT * FROM {s}.{t}").fetchall():
            out += [str(v) for v in row if v is not None]
    return out


def cannot_read(c, table: str) -> bool:
    import duckdb
    try:
        c.execute(f"SELECT * FROM {table} LIMIT 1").fetchall()
        return False
    except duckdb.Error:
        return True


ACCESS_TESTS = {   # each returns True when the rule holds on the analyst's connection
    "analyst: raw customer table not readable": lambda c: cannot_read(c, "raw.customers"),
    "analyst: raw supplier table not readable": lambda c: cannot_read(c, "raw.suppliers"),
    "analyst: no full mobile number": lambda c: not any(PHONE.search(v) for v in all_values(c)),
    "analyst: no full e-mail address of a person": lambda c: not any(
        EMAIL.search(v) and not v.startswith("***") and not ROLE_MAILBOX.match(v) for v in all_values(c)),
    "analyst: no full IBAN": lambda c: not any(IBAN.search(v) for v in all_values(c)),
    "analyst: margin by city still answerable": lambda c: len(c.execute(
        "SELECT city, sum(revenue) - sum(cost) FROM margin_lines GROUP BY 1").fetchall()) == 4,
}


@step
def govern() -> dict:
    """Minimise, mask for the analyst role in its own database, and test access (Lab 4.4)."""
    import csv

    import duckdb

    register = {r["field"]: r for r in csv.DictReader(REGISTER.open(encoding="utf-8"))}
    personal = {f for f, r in register.items() if r["personal"] == "true"}
    with Q.connect(DB) as con:
        fields = ([f"customers.{c}" for c in con.table("raw.customers").columns]
                  + [f"suppliers.{c}" for c in con.table("raw.suppliers").columns])
        # minimise: the mart needs the customer's type and city, nothing else about the customer
        needed = ["customer_id", "customer_type", "city"]
        con.execute(f"""CREATE OR REPLACE TABLE mart.dim_customer_min AS
            SELECT {', '.join(needed)} FROM raw.customers UNION ALL SELECT 'Unknown', 'Unknown', 'Unknown'""")

        # the analyst role: its own database file holding only what it may read (a schema with GRANTs in a warehouse)
        ANALYST_DB.unlink(missing_ok=True)
        con.execute(f"ATTACH '{Q.posix(ANALYST_DB)}' AS analyst")
        con.execute(r"""CREATE TABLE analyst.customers AS
            SELECT customer_id, name, customer_type, city,
                   regexp_replace(contact_name, '(\w)\w*', '\1.', 'g') AS contact_name,
                   left(mobile, 4) || repeat('*', length(mobile) - 6) || right(mobile, 2) AS mobile,
                   regexp_replace(email, '^[^@]+', '***') AS email
            FROM raw.customers""")
        con.execute(r"""CREATE TABLE analyst.suppliers AS
            SELECT supplier_id, name_en, name_ar, country, currency, contact_email,
                   regexp_replace(contact_name, '(\w)\w*', '\1.', 'g') AS contact_name,
                   left(iban, 2) || repeat('*', length(iban) - 6) || right(iban, 4) AS iban
            FROM raw.suppliers""")
        con.execute("""CREATE TABLE analyst.margin_lines AS
            SELECT f.order_id, f.line_no, f.order_date, c.customer_type, c.city, p.category,
                   coalesce(s.country, 'Unknown') AS supplier_country, f.qty_pieces, f.revenue, f.cost, f.freight
            FROM mart.fct_order_line f JOIN mart.dim_customer_min c USING (customer_id)
            JOIN mart.dim_product p USING (product_id) LEFT JOIN mart.dim_supplier s USING (supplier_key)""")
        con.execute("DETACH analyst")

    REPORT["tests"]["register: every customer and supplier field is classified"] = set(fields) <= set(register)
    REPORT["tests"]["register: every level is one of the four national levels"] = all(
        r["level"] in LEVELS for r in register.values())
    REPORT["tests"]["register: no personal field is Public"] = all(register[f]["level"] != "Public" for f in personal)
    REPORT["tests"]["minimisation: no personal customer field reaches the mart"] = not (
        set(needed) & {f.split(".")[1] for f in personal if f.startswith("customers.")})

    analyst = duckdb.connect(str(ANALYST_DB), read_only=True)
    try:
        results = {name: bool(test(analyst)) for name, test in ACCESS_TESTS.items()}
        q5 = {r["city"]: r["margin"] for r in Q.reference("finance_answers")["q5_city_after_freight"]}
        mine = dict(analyst.execute("SELECT city, round(sum(revenue) - sum(cost), 2) FROM margin_lines GROUP BY 1").fetchall())
        results["analyst: question 5 still matches finance after masking"] = all(abs(float(mine[c]) - q5[c]) < 1 for c in q5)
    finally:
        analyst.close()
    REPORT["tests"].update(results)
    REPORT["governance"] = {"register": REGISTER.relative_to(LABS).as_posix(), "fields": len(register),
                            "personal_fields": sorted(personal), "analyst_database": ANALYST_DB.relative_to(LABS).as_posix(),
                            "analyst_tables": ["customers", "suppliers", "margin_lines"]}
    return results


def report():
    with Q.connect(DB) as con:
        for (schema, table) in con.execute("SELECT table_schema, table_name FROM information_schema.tables "
                                            "WHERE table_schema IN ('raw', 'stg', 'mart') ORDER BY 1, 2").fetchall():
            REPORT["row_counts"][f"{schema}.{table}"] = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchall()[0][0]
    (OUT / "run_report.json").write_text(json.dumps(REPORT, indent=1, default=str), encoding="utf-8")
    passed = sum(1 for v in REPORT["tests"].values() if v)
    print(f"\n{passed} of {len(REPORT['tests'])} tests passed; report: {(OUT / 'run_report.json').relative_to(LABS).as_posix()}")
    for k, v in REPORT["tests"].items():
        print(("PASS " if v else "FAIL ") + k)
    return REPORT


def main(batch: str = "fixed", backfill_month: str | None = None) -> dict:
    t = time.perf_counter()
    REPORT.update({"run_id": RUN_ID, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "batch": batch,
                   "backfill_month": backfill_month})
    land_raw()
    ingest_supplier_api()
    ingest_supplier_changes()
    ok = contract_gate("batch_2026-11-01.jsonl" if batch == "broken" else "batch_2026-11-01_fixed.jsonl")
    if ok is False:
        print("contract failed:", REPORT.get("contract_failed_checks"), "- the mart is not refreshed")
        REPORT["mart_refreshed"] = False
    else:
        clean_supplier_prices()
        build_models(all_months=backfill_month is None)
        if backfill_month:
            backfill(backfill_month)
        run_tests()
        write_iceberg()
        govern()
        REPORT["mart_refreshed"] = True
    REPORT["total_seconds"] = round(time.perf_counter() - t, 2)
    return report()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--batch", choices=["fixed", "broken"], default="fixed")
    p.add_argument("--backfill", metavar="YYYY-MM", help="after a fix: rebuild this month of the monthly mart only")
    args = p.parse_args()
    main(args.batch, args.backfill)
