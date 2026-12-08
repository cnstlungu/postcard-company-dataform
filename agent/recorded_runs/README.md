# Recorded runs

Two agents answered the eleven questions in [`../evals.py`](../evals.py) on
5 December 2026. Each folder holds one file per level of preparation, in the
format `score.py` saves: the question, the query the agent wrote, the answer it
returned, the bytes scanned and the verdict.

| Agent | Every layer, no notes (`bare`) | Analytics layer (`curated`) | Analytics layer and notes (`instructed`) |
|---|---|---|---|
| `codex/`: Codex CLI, gpt-6-luna, default reasoning effort (medium) | 1 of 11 | 10 of 11 | 10 of 11 |
| `claude/`: Claude Code CLI, Sonnet 5.5 | 1 of 11 | 11 of 11 | 10 of 11 |

## How they were made

- Data: `QUIRKS=1 SEED=42 DATA_END_DATE=2026-12-03`, built with
  `dataform run --schema-suffix demo`.
- Each question was a separate call to the agent's command-line tool, made from
  an empty directory.
- One run per question. An agent can answer differently on another run, so a
  one-point difference between the two means nothing.
- The two are different models, run with different tools and settings. This is
  not a comparison of vendors.

## What to know before relying on them

- The questions and the scorer were written with the help of Claude, one of the
  two agents tested.
- The answer key for the month-on-month question was corrected after the first
  scoring: it compared this month to today, when sales were loaded only to an
  earlier day. Both runs were judged again with `score.py rescore`, without
  asking the agents again. Only the verdicts on that question changed.
- Traps for one more mistake were added to the answer key afterwards: leaving out
  refunded and cancelled orders while still counting the internal QA accounts.
  Both runs were judged again. Two verdicts in `claude/bare.json` changed from
  "matches neither the answer nor a known mistake" to the mistake they are. No
  answer moved between right and wrong.
- The description of `fact_sales` was corrected after these runs. When they
  were made it said `product_price` was the price charged at the time of sale,
  which it is not, and at the `bare` level the agents were shown that
  description. Neither followed it: the 2025 price question is the one both
  answered correctly at that level, from `total_amount` and `qty`.
- The GCP project in the saved queries is replaced with `your-project`, and
  generated customer email addresses with `generated.customer@example.com`.
  The internal test accounts (`@postcardco.test`) are left as they were.

## Judging them against your own build

Generate and build the same data, copy a folder into `agent/results/`, put your
project in place of the placeholder, and score it again:

```bash
mkdir -p agent/results
cp -r agent/recorded_runs/codex agent/results/codex
sed -i.bak 's/your-project/YOUR_PROJECT_ID/g' agent/results/codex/*.json
python agent/score.py rescore --name codex --suffix demo
```

Several questions are about the current period: last month, this month, this
fiscal year. Their saved queries use today's date, so those verdicts hold for
the day of the run and will differ when the queries are run on a later day. The
other questions do not depend on the date.
