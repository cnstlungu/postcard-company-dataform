#!/usr/bin/env python3
"""Regression checks for the data generator.

Run from the repository root, with the generator's requirements installed:

    python generator/checks.py

Each check stands for a way the generated data has broken the pipeline before.
They run the generator as a subprocess so they exercise the real entry point,
including its environment-variable handling.
"""
import os
import re
import subprocess
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
GENERATE = ROOT / "generator" / "generate.py"

# Each sales feed spells the transaction date differently.
FEEDS = {
    "main.parquet": "bought_date",
    "resellers_type1.parquet": "Created Date",
    "resellers_type2.parquet": "date",
}

# ...and the order status too.
STATUS_COLUMNS = {
    "main.parquet": "status",
    "resellers_type1.parquet": "Order Status",
    "resellers_type2.parquet": "status",
}

# The reseller feeds are a fixed 100,000 rows each and dominate the runtime, so
# the direct feed is nearly free. Keep it large enough that the final-day check
# below cannot pass or fail on a coin flip: over a two-year window, 20,000 rows
# put ~27 on any given day, where 2,000 would leave a 6% chance of none.
N_TRANSACTIONS = "20000"

failures = []


def check(name):
    """Decorator that runs a check and records a failure instead of aborting."""
    def wrap(fn):
        print(f"--- {name}")
        try:
            fn()
        except AssertionError as exc:
            failures.append(name)
            print(f"    FAIL: {exc}")
        else:
            print("    ok")
        return fn
    return wrap


def run_generator(outdir, **env_overrides):
    """Run generate.py into `outdir`; return the CompletedProcess."""
    # The quirks are switched on by a check that asks for them, never by the
    # shell the checks are run from: .env.example invites `export QUIRKS=1`.
    inherited = {k: v for k, v in os.environ.items() if k not in ("QUIRKS", "PRICE_CHANGE_DATE")}
    env = {**inherited, "INPUT_FILES_PATH": str(outdir), "N_TRANSACTIONS": N_TRANSACTIONS}
    env.update({k: str(v) for k, v in env_overrides.items()})
    return subprocess.run(
        [sys.executable, str(GENERATE)],
        env=env, cwd=ROOT, capture_output=True, text=True,
    )


def generate_into(outdir, **env_overrides):
    """Run the generator and insist it succeeded, reporting why if it did not."""
    result = run_generator(outdir, **env_overrides)
    assert result.returncode == 0, (
        f"generator failed ({env_overrides}, rc={result.returncode}):\n"
        f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
    )


def sales_dates(outdir, filename):
    """Every transaction date in one feed, as ISO strings."""
    column = FEEDS[filename]
    values = [str(v) for v in pq.read_table(Path(outdir) / filename).column(column).to_pylist()]
    if filename == "resellers_type2.parquet":
        # This feed writes YYYYMMDD.
        values = [f"{v[:4]}-{v[4:6]}-{v[6:]}" for v in values]
    return values


def declared_calendar():
    """The calendar bounds as declared in the generator and in the Dataform include."""
    py = GENERATE.read_text()
    py_bounds = tuple(
        date(*map(int, m))
        for m in re.findall(r"^CALENDAR_(?:START|END) = date\((\d+), (\d+), (\d+)\)", py, re.M)
    )
    js = (ROOT / "includes" / "calendar.js").read_text()
    js_bounds = tuple(
        date.fromisoformat(m) for m in re.findall(r'^const CALENDAR_(?:START|END) = "([\d-]+)";', js, re.M)
    )
    assert len(py_bounds) == 2, f"could not read CALENDAR_START/END from {GENERATE}"
    assert len(js_bounds) == 2, "could not read CALENDAR_START/END from includes/calendar.js"
    return py_bounds, js_bounds


with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)

    # The calendar the generator enforces has to be the calendar dim_date
    # materialises, or the guard protects the wrong range.
    @check("generator and includes/calendar.js declare the same calendar")
    def _():
        py_bounds, js_bounds = declared_calendar()
        assert py_bounds == js_bounds, f"generate.py says {py_bounds}, calendar.js says {js_bounds}"

    # A window reaching outside dim_date used to generate happily and then fail
    # assert_fact_sales_date_key_valid in BigQuery, long after the generator ran.
    @check("a window outside dim_date is refused up front")
    def _():
        result = run_generator(tmp / "reject", DATA_WINDOW_MONTHS=600, DATA_END_DATE="2026-09-14")
        assert result.returncode != 0, "generator accepted a window wider than the calendar"
        assert "dim_date" in result.stderr, f"unhelpful rejection message: {result.stderr!r}"

    # DATA_END_DATE defaulted to today, so a pinned SEED alone did not pin the
    # dataset: the same settings produced different dates on consecutive days.
    @check("SEED + DATA_END_DATE reproduce a dataset exactly")
    def _():
        first, second = tmp / "repro_1", tmp / "repro_2"
        for out in (first, second):
            generate_into(out, SEED=42, DATA_END_DATE="2026-09-14")
        for filename in FEEDS:
            assert (first / filename).read_bytes() == (second / filename).read_bytes(), \
                f"{filename} differs between two identically configured runs"

    @check("a different DATA_END_DATE produces a different dataset")
    def _():
        other = tmp / "other_day"
        generate_into(other, SEED=42, DATA_END_DATE="2026-09-15")
        assert (other / "main.parquet").read_bytes() != (tmp / "repro_1" / "main.parquet").read_bytes(), \
            "DATA_END_DATE had no effect on the generated data"

    @check("every sales date lies within the requested window and the calendar")
    def _():
        (cal_start, cal_end), _js = declared_calendar()
        end = date(2026, 9, 14)
        start = end - timedelta(days=round(24 * 30.44))
        for filename in FEEDS:
            values = sales_dates(tmp / "repro_1", filename)
            lo, hi = min(values), max(values)
            assert lo >= start.isoformat(), f"{filename} starts at {lo}, before the window at {start}"
            assert hi <= end.isoformat(), f"{filename} ends at {hi}, after the window at {end}"
            assert lo >= cal_start.isoformat() and hi <= cal_end.isoformat(), \
                f"{filename} spans {lo}..{hi}, outside dim_date {cal_start}..{cal_end}"

    # The window used to be sampled in seconds and stop at midnight on the final
    # day, leaving that day a single reachable instant and so always empty --
    # which on the default settings means today never has any sales.
    @check("the final day of the window carries sales")
    def _():
        end = date(2026, 9, 14).isoformat()
        for filename in FEEDS:
            values = sales_dates(tmp / "repro_1", filename)
            on_last_day = sum(1 for v in values if v == end)
            assert on_last_day > 0, f"{filename} has no sales on {end}, the final day of the window"
            print(f"      {filename:26} {on_last_day:>5} rows dated {end}")

    # The quirks are opt-in. A default run has to stay the clean dataset the
    # README describes.
    @check("without QUIRKS every order is completed and no test account exists")
    def _():
        for filename, column in STATUS_COLUMNS.items():
            statuses = {str(v).lower() for v in pq.read_table(tmp / "repro_1" / filename).column(column).to_pylist()}
            assert statuses == {"completed"}, f"{filename} has statuses {statuses} without QUIRKS"
        emails = pq.read_table(tmp / "repro_1" / "customers.parquet").column("email").to_pylist()
        assert not any(e.endswith("@postcardco.test") for e in emails), "test accounts in a default run"

    # Quirks draw from their own random stream, so that switching them on adds
    # to the base dataset instead of reshuffling it.
    @check("QUIRKS layers on top of the base dataset without redrawing it")
    def _():
        generate_into(tmp / "quirks", SEED=42, DATA_END_DATE="2026-09-14", QUIRKS=1)
        base = pq.read_table(tmp / "repro_1" / "main.parquet").to_pydict()
        quirky = pq.read_table(tmp / "quirks" / "main.parquet").to_pydict()
        n = len(base["transaction_id"])
        for column in ("transaction_id", "customer_id", "product_id", "qty", "bought_date"):
            assert quirky[column][:n] == base[column], f"QUIRKS changed {column} of the base transactions"

    @check("QUIRKS plants test accounts, refunds and a price increase")
    def _():
        customers = pq.read_table(tmp / "quirks" / "customers.parquet").to_pydict()
        test_ids = {i for i, e in zip(customers["customer_id"], customers["email"]) if e.endswith("@postcardco.test")}
        assert len(test_ids) == 20, f"expected 20 test accounts, found {len(test_ids)}"

        main = pq.read_table(tmp / "quirks" / "main.parquet").to_pydict()
        test_orders = sum(1 for c in main["customer_id"] if c in test_ids)
        assert test_orders == 20 * 150, f"expected 3000 test orders, found {test_orders}"

        for filename, column in STATUS_COLUMNS.items():
            statuses = {str(v).lower() for v in pq.read_table(tmp / "quirks" / filename).column(column).to_pylist()}
            assert statuses == {"completed", "refunded", "cancelled"}, f"{filename} has statuses {statuses}"

        # A repriced product sells at two unit prices; the products feed keeps one.
        unit_prices = {}
        for product, amount, qty in zip(main["product_id"], main["amount"], main["qty"]):
            unit_prices.setdefault(product, set()).add(round(amount / qty, 2))
        repriced = sum(1 for prices in unit_prices.values() if len(prices) == 2)
        assert repriced > 0, "no product sold at two prices; the price increase did not reach the sales"
        assert max(len(p) for p in unit_prices.values()) == 2, "a product sold at more than two prices"
        print(f"      {len(test_ids)} test accounts, {test_orders} test orders, {repriced} repriced products")

if failures:
    print(f"\n{len(failures)} check(s) failed: {', '.join(failures)}")
    sys.exit(1)
print("\nAll generator checks passed.")
