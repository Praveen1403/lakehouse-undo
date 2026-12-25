"""plan, apply and replay on the real stack: `make test-live`. About 5 minutes, starting from a fresh `make up`.

The expected rows come from the pipeline itself: the same stack, before the bad load, read by a separate Spark job.
"""

import json
import shutil
import subprocess
import sys
from pathlib import Path

from undo import catalog

SPARK = ["docker", "compose", "run", "--rm", "-T", "-v", "./tests/spark:/tests:ro"]
SUBMIT = ["spark", "/opt/spark/bin/spark-submit", "--conf", "spark.sql.catalog.lake.uri=http://lakekeeper:8181/catalog"]
EIGHT = ["raw_orders", "clean_orders", "customer_totals", "daily_sales", "product_sales", "top_customers", "sales_summary", "kpi_report"]
OTHERS = {"demo.web_visits", "demo.staff"}


def run(args, ok=(0,)):
    done = subprocess.run(args, capture_output=True, text=True)
    if done.returncode not in ok:
        sys.exit(f"FAIL: {' '.join(args)} gave {done.returncode}\n{done.stdout[-3000:]}\n{done.stderr[-3000:]}")
    return done.stdout + done.stderr


def undo(*args, ok=0):
    return run(["uv", "run", "undo", *args], ok=(ok,))


def jobs(*names, bad=False):
    run([*SPARK, *(["-e", "BAD=1"] if bad else []), "spark", "sh", "/demo/run.sh", *names])


def dump():
    out = run([*SPARK, *SUBMIT, "--conf", "spark.extraListeners=", "/tests/dump.py"])
    return dict(json.loads(line[5:]) for line in out.splitlines() if line.startswith("DUMP "))


def places():
    """Where each table's metadata is. Any commit at all changes this."""
    lake, names = catalog._open()
    return {dotted: lake.load_table(name).metadata_location for dotted, name in names.items()}


def head(table):
    return str(catalog.read_tables()[f"demo.{table}"].current)


def plan(table):
    undo("plan", f"demo.{table}", head(table))
    return json.loads(Path("plan.json").read_text())["tables"]


def check(what, ok, detail=""):
    print("PASS" if ok else "FAIL", what, detail if not ok else "", flush=True)
    if not ok:
        sys.exit(1)


def main():
    run(["make", "demo"])
    start = dump()
    jobs(*EIGHT)
    good = dump()  # what a pipeline looks like that never had a bad load
    check("the good load changed all 8 tables", {t for t in start if start[t] != good[t]} == set(EIGHT), start.keys())
    plan("raw_orders")
    undo("apply", "plan.json")
    check("apply gives the earlier rows back", dump() == start)

    run(["make", "break"])
    check("the bad load reached 8 tables", {t for t, rows in dump().items() if rows != good[t]} == set(EIGHT))
    moves, before = plan("raw_orders"), places()
    check("the plan lists 8 tables", {m["table"] for m in moves} == {f"demo.{t}" for t in EIGHT})
    for stale in (0, 4, 7):
        wrong = [m | {"expected_snapshot": m["restore_snapshot"]} if i == stale else m for i, m in enumerate(moves)]
        state = catalog.commit(wrong)
        check(f"a commit with table {stale + 1} of 8 out of date is refused whole", state[0] == "rejected" and places() == before, state)

    jobs("kpi_report")
    before = places()
    said = undo("apply", "plan.json", ok=1)
    check("a table changed after planning: apply refuses and moves nothing", "demo.kpi_report" in said and places() == before, said)
    plan("raw_orders")
    before = places()
    undo("apply", "plan.json")
    after = places()
    check("apply moves the 8 tables and not the other 2", {t for t in after if after[t] != before[t]} == before.keys() - OTHERS)
    check("the rows are those from before the bad load", dump() == start)
    check("a second apply changes nothing", "Already applied" in undo("apply", "plan.json") and places() == after)

    text = Path("demo/jobs.yaml").read_text()
    Path("plan-broken-jobs.yaml").write_text(text.replace("/demo/run.sh product_sales", "/demo/run.sh no_such_job"))
    said = undo("replay", "plan.json", "--jobs", "plan-broken-jobs.yaml", ok=1)
    # 9 job runs: the 8 of the bad load, and kpi_report once more from above
    check("replay stops at the job that fails", "STOPPED at 5/9" in said, said)
    said = undo("replay", "plan.json", "--jobs", "demo/jobs.yaml")
    check("replay continues there", "4/9" not in said and "5/9" in said and "All 9" in said, said)
    check("the rows are those of a pipeline without the bad load", dump() == good)

    run([*SPARK, *SUBMIT, "/tests/bad_day.py"])
    bad = head("daily_sales")
    jobs("sales_summary", "kpi_report")
    undo("plan", "demo.daily_sales", bad)
    listed = {m["table"] for m in json.loads(Path("plan.json").read_text())["tables"]}
    check("a bad load halfway: only the tables after it", listed == {"demo.daily_sales", "demo.sales_summary", "demo.kpi_report"}, listed)
    before = places()
    undo("apply", "plan.json")
    after = places()
    check("only those 3 moved", {t for t in after if after[t] != before[t]} == listed)
    check("and all rows are right again", dump() == good)
    Path("plan-broken-jobs.yaml").unlink()
    print("ALL PASS")


if __name__ == "__main__":
    assert shutil.which("docker")
    main()
