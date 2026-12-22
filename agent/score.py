#!/usr/bin/env python3
"""Score an agent that writes SQL against questions with known answers.

    python agent/score.py key                      # the answer key, and each known wrong answer
    python agent/score.py reference                # score the reference queries: naive vs curated
    python agent/score.py run --agent-cmd 'CMD'    # score a live agent at every level
    python agent/score.py run --agent-cmd 'CMD' --name codex   # keep it in results/codex/
    python agent/score.py rescore --name codex     # judge a saved run again, without the agent

An agent here is any command that reads a prompt on stdin and prints a reply
containing one SQL query. The scorer runs that query in BigQuery and compares
the first row of the result with the answer key, so it does not matter which
model or product sits behind the command.

`run` asks the same questions at three levels of preparation:

    bare        the agent sees every layer of the warehouse, as deployed
    curated     the agent sees only the analytics dataset
    instructed  the analytics dataset plus agent/instructions.md

Needs the `bq` CLI, authenticated, and no Python packages. Project and location
come from workflow_settings.yaml unless given. Use --suffix when the datasets
were built with `dataform run --schema-suffix`.
"""
import argparse
import concurrent.futures
import datetime
import json
import math
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evals import EVALS, RULES  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
RESULTS = Path(__file__).resolve().parent / "results"

# What the agent is told exists at each level: (layers, include instructions).
LEVELS = {
    "bare": (["raw_input", "raw", "staging", "core"], False),
    "curated": (["analytics"], False),
    "instructed": (["analytics"], True),
}

# A query from an agent may be wrong in expensive ways. Refuse anything that
# would bill more than this.
MAX_BYTES_BILLED = 1_000_000_000

# It may also not be a query at all. The scorer runs under your own credentials,
# and a DROP or a CREATE OR REPLACE bills nothing, so the cap above does not
# stop it. Only a statement BigQuery itself classifies as this is run.
READ_ONLY_STATEMENT = "SELECT"

DEFAULT_TOLERANCE = {"number": 0.005, "percent": 0.25}  # relative; percentage points

# Prevent hung bq CLI invocations from blocking scoring runs indefinitely.
BQ_TIMEOUT = 120

# Cap the number of columns inspected in a single answer row to prevent
# SELECT * / shotgun queries from accidentally matching.
MAX_ANSWER_COLUMNS = 10

_PERCENT_COL_RE = re.compile(r"pct|percent|rate|ratio|share", re.I)


class BigQueryError(Exception):
    pass


class Warehouse:
    def __init__(self, project, location, suffix):
        self.project, self.location = project, location
        self.suffix = f"_{suffix}" if suffix else ""

    def dataset(self, layer):
        return f"{self.project}.postcard_company_{layer}{self.suffix}"

    def fill(self, sql):
        """Resolve the {raw}/{core}/{analytics} placeholders of an eval query."""
        return sql.replace("{rules}", RULES.strip()).format(
            raw=self.dataset("raw"), core=self.dataset("core"), analytics=self.dataset("analytics"),
        )

    def _bq(self, sql, *flags, timeout=BQ_TIMEOUT):
        cmd = ["bq", "query", f"--project_id={self.project}", f"--location={self.location}",
               "--use_legacy_sql=false", "--format=json", "--quiet", *flags]
        # The query goes in on stdin: one that opens with a `--` comment would
        # otherwise be read as a flag.
        try:
            proc = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            raise BigQueryError(f"bq query timed out after {timeout}s") from exc
        if proc.returncode != 0:
            raise BigQueryError((proc.stdout + proc.stderr).strip())
        return proc.stdout.strip()

    def rows(self, sql, max_rows=50):
        out = self._bq(sql, f"--max_rows={max_rows}", f"--maximum_bytes_billed={MAX_BYTES_BILLED}")
        return json.loads(out) if out else []

    def dry_run(self, sql):
        """Validate a query without running it: (bytes it would process, statement type).

        The type is BigQuery's own: SELECT, or for example DROP_TABLE,
        CREATE_TABLE_AS_SELECT, or SCRIPT for more than one statement.
        """
        stats = json.loads(self._bq(sql, "--dry_run"))["statistics"]
        return int(stats.get("totalBytesProcessed") or 0), stats.get("query", {}).get("statementType", "")

    def describe(self, layers):
        """The tables, columns and descriptions of some layers, as prompt text."""
        parts = []
        for layer in layers:
            ds = self.dataset(layer)
            rows = self.rows(f"""
                SELECT c.table_name, t.table_type, o.option_value AS table_description,
                       c.column_name, c.data_type, p.description
                FROM `{ds}.INFORMATION_SCHEMA.COLUMNS` c
                JOIN `{ds}.INFORMATION_SCHEMA.TABLES` t USING (table_name)
                LEFT JOIN `{ds}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` p
                  ON p.table_name = c.table_name AND p.field_path = c.column_name
                LEFT JOIN `{ds}.INFORMATION_SCHEMA.TABLE_OPTIONS` o
                  ON o.table_name = c.table_name AND o.option_name = 'description'
                ORDER BY c.table_name, c.ordinal_position
            """, max_rows=5000)
            tables = {}
            for r in rows:
                tables.setdefault(r["table_name"], []).append(r)
            for name, columns in tables.items():
                head = columns[0]
                parts.append(f"Table `{ds}.{name}` ({head['table_type'].lower()})")
                if head.get("table_description"):
                    parts.append("  " + _unquote(head["table_description"]))
                for c in columns:
                    note = f" -- {c['description']}" if c.get("description") else ""
                    parts.append(f"  - {c['column_name']} {c['data_type']}{note}")
                parts.append("")
        return "\n".join(parts)


def _unquote(option_value):
    """TABLE_OPTIONS returns a description as a quoted SQL string literal."""
    try:
        return json.loads(option_value)
    except (TypeError, ValueError):
        return str(option_value).strip('"')


def settings(path=None):
    """Project and location from workflow_settings.yaml, if it is there."""
    path = ROOT / "workflow_settings.yaml" if path is None else Path(path)
    text = path.read_text() if path.exists() else ""

    def find(key):
        m = re.search(rf"^{key}:\s*['\"]?([^'\"#\s]+)['\"]?", text, re.M)
        return m.group(1) if m else None

    return find("defaultProject"), find("defaultLocation")


# --- Comparing answers -------------------------------------------------------

def _number(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


UP_WORDS = {"up", "increase", "increased", "higher", "rose", "grew", "growth", "gain"}
DOWN_WORDS = {"down", "decrease", "decreased", "lower", "fell", "decline", "declined", "drop", "dropped"}


def _direction(row):
    """+1 or -1 when a short text cell of the row says which way a change went, else 0."""
    said = set()
    for cell in row:
        if not isinstance(cell, str) or _number(cell) is not None:
            continue
        words = re.findall(r"[a-z]+", cell.casefold())
        if len(words) > 3:  # a sentence of explanation, not a direction
            continue
        if UP_WORDS & set(words):
            said.add(1)
        if DOWN_WORDS & set(words):
            said.add(-1)
    return said.pop() if len(said) == 1 else 0


def matches(value, expected, kind, tolerance, row=None):
    """Whether one cell of an agent's result is the same answer as `expected`.

    `row` is the whole first row the cell came from. It decides two things a
    single cell cannot: whether a NULL is the answer, and which way a
    percentage given without a sign points.
    """
    row = [value] if row is None else row
    if kind == "text":
        return value is not None and str(value).strip().casefold() == str(expected).strip().casefold()
    want = _number(expected)
    if want is None:
        return False
    if value is None:
        # No rows, or an aggregate over no rows, is an answer of zero. A NULL
        # beside other cells is only an empty column, and says nothing.
        if len(row) > 1:
            return False
        got = 0.0
    else:
        got = _number(value)
    if got is None:
        return False
    if kind == "percent":
        # Accept -6.8, or the fraction -0.068. The sign is part of the answer:
        # opposite signs never match even within tolerance, a contradicting
        # direction cell ("up" vs negative, "down" vs positive) rejects, and
        # an unsigned positive magnitude for a negative expected value counts
        # only when another cell says "down".
        if value is None and want != 0:
            return False
        direction = _direction(row)
        if (want > 0 and direction < 0) or (want < 0 and direction > 0):
            return False
        for g in (got, got * 100):
            if want * g < 0:
                if want < 0 < g and direction < 0 and abs(g + want) <= tolerance:
                    return True
                continue
            if abs(g - want) <= tolerance:
                return True
        return False
    if want == 0:
        return got == 0
    return abs(got - want) <= tolerance * abs(want)


def judge(result_rows, eval_, key):
    """PASS, or the known mistake the answer matches, or WRONG."""
    kind = eval_["kind"]
    tolerance = eval_.get("tolerance", DEFAULT_TOLERANCE.get(kind))
    if result_rows:
        row_dict = result_rows[0]
        if len(row_dict) > MAX_ANSWER_COLUMNS:
            return "WRONG", f"too many columns ({len(row_dict)}); expected a focused answer row"
        first = list(row_dict.values())
        if kind == "percent" and len(row_dict) > 1:
            pct_cells = [v for col, v in row_dict.items() if _PERCENT_COL_RE.search(col)]
            candidates = pct_cells if pct_cells else first
        else:
            candidates = first
    else:
        first = [None]
        candidates = first

    if any(matches(v, key["expected"], kind, tolerance, first) for v in candidates):
        if len(candidates) > 1:
            for column, label in eval_["traps"]:
                trap_val = key.get(column)
                if trap_val is None or matches(trap_val, key["expected"], kind, tolerance):
                    continue
                if kind != "text" and _number(trap_val) == 0:
                    continue
                if any(
                    matches(v, trap_val, kind, tolerance, first)
                    and not matches(v, key["expected"], kind, tolerance, first)
                    for v in candidates
                ):
                    return "WRONG", f"ambiguous: row also matched a known mistake ({label})"
        return "PASS", ""
    for column, label in eval_["traps"]:
        if any(matches(v, key[column], kind, tolerance, first) for v in candidates):
            return "TRAP", label
    return "WRONG", "matches neither the answer nor a known mistake"


def shown(result_rows):
    """The first row of a result, compactly, for the report."""
    if not result_rows:
        return "(no rows)"
    cells = []
    for v in result_rows[0].values():
        n = _number(v)
        cells.append(str(v) if n is None else f"{n:,.2f}".rstrip("0").rstrip("."))
    return " | ".join(cells)


def answer_key(wh):
    """Run every eval's key_sql: {id: {"expected": ..., <trap column>: ...}}."""
    def one(e):
        return e["id"], wh.rows(wh.fill(e["key_sql"]))[0]
    with concurrent.futures.ThreadPoolExecutor(5) as pool:
        return dict(pool.map(one, EVALS))


NO_KEY = "the answer key is empty for this question: the data does not cover what it asks about"


def warn_of_empty_keys(key):
    """Say which questions the data cannot answer, so they are not read as the agent's misses."""
    empty = [e for e in EVALS if key[e["id"]]["expected"] is None]
    for e in empty:
        print(f"warning: no answer in this data for \"{e['question']}\". It will be reported as an "
              f"ERROR, whatever the agent replies. See the README on the data the questions assume.",
              file=sys.stderr)


# --- Getting SQL from an agent ----------------------------------------------

PROMPT = """You are a data analyst at the Postcard Company. A colleague has asked you a question.
Answer it by writing one BigQuery Standard SQL query. Today's date is {today}.

These are the tables you can query:

{schema}
{instructions}
Question: {question}

Reply with the query in a ```sql block. Use the fully qualified table names shown above.
The first row of the result must hold the answer."""


def extract_sql(reply):
    blocks = re.findall(r"```([a-zA-Z0-9_-]*)[ \t]*\r?\n(.*?)```", reply, re.S)
    tagged = [body for lang, body in blocks if lang.casefold() in {"sql", "googlesql", "bigquery"}]
    if tagged:
        return tagged[-1].strip()
    untagged = [body for lang, body in blocks if lang == ""]
    if untagged:
        return untagged[-1].strip()
    return reply.strip()


def ask(agent_cmd, prompt, timeout):
    # Run from an empty directory, so an agent that reads its working directory
    # finds nothing there: no repository, no answer key.
    with tempfile.TemporaryDirectory() as empty:
        proc = subprocess.run(shlex.split(agent_cmd), input=prompt, capture_output=True,
                              text=True, cwd=empty, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"agent command failed: {(proc.stderr or proc.stdout).strip()[:300]}")
    return extract_sql(proc.stdout)


# --- Scoring -----------------------------------------------------------------

def score(wh, key, get_sql, label, workers, folder=RESULTS):
    """Score one set of queries. `get_sql(eval)` returns the SQL to run."""
    def one(e):
        record = {"id": e["id"], "question": e["question"], "expected": key[e["id"]]["expected"]}
        try:
            if record["expected"] is None:
                raise RuntimeError(NO_KEY)
            record["sql"] = sql = get_sql(e)
            record["bytes"], statement = wh.dry_run(sql)
            if statement != READ_ONLY_STATEMENT:
                raise RuntimeError(f"not run: the reply is a {statement or 'statement of unknown type'}, "
                                   f"and only a single {READ_ONLY_STATEMENT} is run")
            rows = wh.rows(sql)
            record["answer"] = shown(rows)
            record["verdict"], record["why"] = judge(rows, e, key[e["id"]])
        except Exception as exc:
            # Anything that goes wrong with one question is that question's
            # verdict. Letting it escape would lose the rest of the level,
            # after the agent has been paid to answer it.
            text = str(exc).strip()
            record.update(verdict="ERROR", why=text.splitlines()[0][:160] if text else type(exc).__name__)
        return record

    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        records = list(pool.map(one, EVALS))

    passed = sum(r["verdict"] == "PASS" for r in records)
    scanned = sum(r.get("bytes", 0) for r in records)
    print(f"\n{label}: {passed}/{len(records)} correct, {scanned / 1e6:,.1f} MB scanned")
    for r in records:
        answer = r.get("answer", "")
        print(f"  {r['verdict']:5}  {r['question']}")
        print(f"         answered {answer or '-'}; expected {shown([{'x': r['expected']}])}"
              f"; {r.get('bytes', 0) / 1e6:,.1f} MB")
        if r["verdict"] != "PASS":
            print(f"         {r['why']}")

    folder.mkdir(parents=True, exist_ok=True)
    out = folder / f"{re.sub(r'[^a-z0-9]+', '_', label.lower()).strip('_')}.json"
    out.write_text(json.dumps(records, indent=2, default=str) + "\n")
    return passed, len(records), scanned


def main():
    project, location = settings()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["key", "reference", "run", "rescore"])
    parser.add_argument("--project", default=project, help="GCP project (default: workflow_settings.yaml)")
    parser.add_argument("--location", default=location or "EU", help="BigQuery location")
    parser.add_argument("--suffix", default="", help="schema suffix the datasets were built with, e.g. demo")
    parser.add_argument("--agent-cmd", help="command that reads a prompt on stdin and prints SQL (run)")
    parser.add_argument("--name", help="name for this agent; its results go to agent/results/NAME/ (run, rescore)")
    parser.add_argument("--level", choices=[*LEVELS, "all"], default="all", help="preparation level (run)")
    parser.add_argument("--timeout", type=int, default=300, help="seconds to wait for the agent per question")
    parser.add_argument("--workers", type=int, default=4, help="questions to work on at once")
    args = parser.parse_args()
    if not args.project:
        parser.error("no project: pass --project or create workflow_settings.yaml")
    if args.command == "run" and not args.agent_cmd:
        parser.error("run needs --agent-cmd")
    if args.command == "run":
        try:
            program = shlex.split(args.agent_cmd)[0]
        except (ValueError, IndexError):
            parser.error("--agent-cmd is not a command: check its quoting")
        if not shutil.which(program):
            parser.error(f"--agent-cmd: no such command: {program}")
    if args.name and not re.fullmatch(r"[A-Za-z0-9._-]+", args.name):
        parser.error("--name may hold letters, digits, dot, dash and underscore")
    if args.command == "rescore" and not args.name:
        parser.error("rescore needs --name")
    folder = RESULTS / args.name if args.name and args.command in ("run", "rescore") else RESULTS
    if args.command == "rescore" and not folder.is_dir():
        parser.error(f"no saved run at {folder.relative_to(ROOT)}/")

    wh = Warehouse(args.project, args.location, args.suffix)
    key = answer_key(wh)
    warn_of_empty_keys(key)

    if args.command == "key":
        for e in EVALS:
            row = key[e["id"]]
            print(f"\n{e['question']}")
            print(f"  answer: {shown([{'x': row['expected']}])}")
            seen = set()
            for column, label in e["traps"]:
                if label not in seen:
                    seen.add(label)
                    print(f"  not {shown([{'x': row[column]}])}: {label}")
        return

    totals = []
    if args.command == "reference":
        for name in ("naive", "curated"):
            totals.append((name, *score(wh, key, lambda e, n=name: wh.fill(e[f"{n}_sql"]),
                                        f"reference {name}", args.workers)))
    elif args.command == "rescore":
        # Run the queries a saved run recorded again and judge them against the
        # key as it is now. The agent is not asked anything.
        for level in LEVELS:
            saved = folder / f"{level}.json"
            if not saved.exists():
                continue
            queries = {r["id"]: r.get("sql") for r in json.loads(saved.read_text())}

            def get_sql(e, queries=queries):
                if not queries.get(e["id"]):
                    raise RuntimeError("the saved run has no query for this question")
                return queries[e["id"]]
            totals.append((level, *score(wh, key, get_sql, level, args.workers, folder)))
    else:
        today = datetime.date.today().isoformat()
        instructions = (Path(__file__).resolve().parent / "instructions.md").read_text()
        for level in (LEVELS if args.level == "all" else [args.level]):
            layers, instructed = LEVELS[level]
            schema = wh.describe(layers)
            guidance = f"\nYour team's notes on working with this data:\n\n{instructions}\n" if instructed else ""

            def get_sql(e):
                return ask(args.agent_cmd, PROMPT.format(today=today, schema=schema, instructions=guidance,
                                                         question=e["question"]), args.timeout)
            totals.append((level, *score(wh, key, get_sql, level, args.workers, folder)))

    print("\nSummary")
    for name, passed, total, scanned in totals:
        print(f"  {name:10} {passed:>2}/{total} correct   {scanned / 1e6:>8,.1f} MB scanned")
    print(f"\nQueries and verdicts saved under {folder.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
