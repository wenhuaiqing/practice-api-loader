# Practice API loader

Loads practitioners and appointments into Delta tables. On day 0 it loaded 1,000 appointments. On day 1 it read 88 rows instead of 1,025, added 25 and updated 43 (three of them deletions).

```
pip install -r requirements.txt          # Python 3.11+
python mock_api.py                       # in another terminal
export PRACTICE_API_KEY=exercise-key-2026
python loader.py                         # add --full to re-read everything
python trace.py appointments A000017     # every version of a record the API returned
python -m pytest
```

Both load reports are in `data/reports`, the tables in `data/tables`, and a readable extract in `sample`.

## Decisions

- **Delta tables.** A load either completes or changes nothing, earlier row versions stay queryable, and Fabric, Databricks and DuckDB can all read them.
- **Partitioned by month of appointment, in Sydney time.** Daily partitions would hold about 8 rows each here. Practitioners has 25 rows, so it isn't partitioned; that is one line in the config.
- **One row per appointment, updated in place.** Finance can't double-count by forgetting a filter. Deleted appointments stay, marked `deleted`. Rows that vanish without being marked get a `_missing_since` date on the next full read.
- **The restart point is the newest `updated_at` in the table**, less 24 hours for late updates. There is no separate state file to fall out of step.
- **Every response is saved before it is parsed**, including errors. Each table row names the file it came from.
- **Doubtful values are kept and labelled** in `_issues`. If a required field is unusable in more than 20% of rows, the load stops before writing.

**At a few hundred million rows**, the layout holds but this process does not: it keeps each run in memory and matches on `id` across every month. I would run the merge in Spark, cluster files by `id`, and split the first load into `updated_at` windows.

## What I did not trust

**Config** (edits are marked `CHANGED`): it hid deletions, and it expected an `updated_at` that practitioners don't have.

**API:** the cursor never ends, and pages can overlap. If appointments change during a read, later pages shift and rows get skipped. In my test a simple loader permanently lost 21 appointments, so this one detects the shift and reads again.

**Data:**
- A third of start times have no timezone. I read them as Sydney time because their spread of hours matches the rows that do have one. Nothing in the data falls in daylight saving, so **please confirm this with the vendor**.
- Fees appear on every status. All day-0 fees total $128,487, but attended appointments only $31,644. Revenue reports need an agreed rule.
- 256 appointments are still "Booked" although their dates have passed, and 120 were marked attended or no-show before they started. I loaded them as they are.

## How I verified it

The tests run the loader against the mock server and compare the tables with the server's own records over three days. They also cover a failed load, a renamed field, a new field, vanished rows and a server reset. I then broke the loader or config in five ways, such as ignoring deletions, and the tests caught each one.

**AI use:** Claude Code wrote the loader, the tests and the first draft of this README. The checks above are how its output was tested.

## With another day

- Schedule a weekly `--full` run, which catches vanished rows and updates over 24 hours late, and alert on any report that isn't `ok`.
- Restrict access to `data/raw` and the phone column, and set a retention period. They hold client contact details.
- Build a reporting view that leaves out deleted and missing rows.
- Keep dated practitioner history for reports on past periods.
