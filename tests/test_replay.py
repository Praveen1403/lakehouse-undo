"""`replay` without Spark: a fake job writes a new snapshot to its table, or fails the way a test wants."""

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_apply import undo as _undo
from test_apply import world  # noqa: F401
from undo import cli

ORDER = ["raw_orders", "clean_orders", "customer_totals", "daily_sales", "product_sales", "top_customers", "sales_summary", "kpi_report"]


@pytest.fixture
def jobs(world, monkeypatch):  # noqa: F811
    """`ran` lists the jobs that were run. `fail` maps a job to (writes first, exit code)."""
    ran, fail, new = [], {}, iter(range(1, 99))

    def run(command):
        name = command[-1]
        ran.append(name)
        writes, code = fail.get(name, (True, 0))
        if writes:
            world.tables[f"demo.{name}"].current = next(new)
        if code == "left":
            raise KeyboardInterrupt
        return code and str(code)

    monkeypatch.setattr(cli, "run_job", run)
    Path("jobs.yaml").write_text("".join(f"{name}: run {name}\n" for name in ORDER))
    assert _undo(monkeypatch, "apply", "plan.json") == 0
    return SimpleNamespace(world=world, ran=ran, fail=fail)


def replay(monkeypatch, *more, plan="plan.json"):
    monkeypatch.setattr(sys, "argv", ["undo", "replay", plan, *more])
    with pytest.raises(SystemExit) as stop:
        cli.main()
    return stop.value.code


def test_runs_every_job_once_in_order(jobs, monkeypatch):
    assert replay(monkeypatch) == 0
    assert jobs.ran == ORDER
    assert replay(monkeypatch) == 0 and jobs.ran == ORDER  # nothing left to do


def test_not_applied_yet_refuses(jobs, monkeypatch):
    jobs.world.tables["demo.staff"].current = 5  # not in the plan
    jobs.world.tables["demo.kpi_report"].current = 6
    assert "Run `undo apply` first" in replay(monkeypatch) and not jobs.ran


@pytest.mark.parametrize("how", [1, "interrupted"])
def test_a_job_that_failed_before_writing_runs_again(jobs, monkeypatch, how):
    jobs.fail["daily_sales"] = (False, how)
    assert replay(monkeypatch) == 1 and jobs.ran == ORDER[:4]
    jobs.fail.clear()
    assert replay(monkeypatch) == 0 and jobs.ran == ORDER[:4] + ORDER[3:]


@pytest.mark.parametrize("how", [1, "interrupted"])
def test_a_job_that_failed_after_writing_does_not_run_again(jobs, monkeypatch, how):
    jobs.fail["raw_orders"] = (True, how)  # an append: twice would double the rows
    assert replay(monkeypatch) == 1
    assert replay(monkeypatch) == 0 and jobs.ran == ORDER


@pytest.mark.parametrize("wrote", [True, False])
def test_a_job_left_behind_is_not_started_again(jobs, monkeypatch, wrote):
    jobs.fail["raw_orders"] = (False, "left")
    assert replay(monkeypatch) == 1
    jobs.fail.clear()
    assert "did not see this job end" in replay(monkeypatch) and jobs.ran == ["raw_orders"]
    if wrote:  # it finished on its own in the meantime
        jobs.world.tables["demo.raw_orders"].current = 98
    assert replay(monkeypatch, "--job-ended") == 0
    assert jobs.ran == (ORDER if wrote else ["raw_orders"] + ORDER)


def test_ctrl_c_waits_for_the_job_to_end(tmp_path):
    """A real Ctrl-C, sent to the whole process group as a terminal does: the job goes on to its end."""
    done = tmp_path / "done"
    job = f"echo started; sleep 1; echo x > {done}"
    code = f"from undo import cli; print('says', cli.run_job(['sh', '-c', {job!r}]))"
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, start_new_session=True)
    assert p.stdout.readline() == "started\n"
    os.killpg(p.pid, signal.SIGINT)
    assert "says interrupted" in p.communicate(timeout=20)[0] and done.exists()


def test_a_later_plan_does_not_remove_what_replay_needs(jobs, monkeypatch):
    kept = [p.name for p in Path().glob("plan-*.applied.json")]
    Path("plan.json").unlink()  # what `undo plan` does first
    assert len(kept) == 1 and replay(monkeypatch, plan=kept[0]) == 0 and jobs.ran == ORDER


def test_a_job_that_writes_nothing_stops(jobs, monkeypatch, capsys):
    jobs.fail["raw_orders"] = (False, 0)
    assert replay(monkeypatch) == 1 and jobs.ran == ["raw_orders"]
    assert "wrote nothing to demo.raw_orders" in capsys.readouterr().out


def test_a_change_from_outside_stops(jobs, monkeypatch):
    jobs.fail["daily_sales"] = (False, 1)
    replay(monkeypatch)
    jobs.world.tables["demo.kpi_report"].current = 7
    assert "something else changed demo.kpi_report" in replay(monkeypatch) and jobs.ran == ORDER[:4]


def test_a_missing_command_refuses_before_anything_runs(jobs, monkeypatch):
    Path("jobs.yaml").write_text("raw_orders: run raw_orders\n")
    assert "no command for these" in replay(monkeypatch) and not jobs.ran
    Path("jobs.yaml").write_text("- nonsense")
    assert "cannot read jobs.yaml" in replay(monkeypatch)
    Path("jobs.yaml").unlink()
    assert "there is no jobs.yaml" in replay(monkeypatch)


def saved(*undone):
    """undone: (table, snapshot, minute, runs, jobs, reason)"""
    return {"tables": [{"table": t, "undone": [{"snapshot": s, "at_ms": at, "runs": runs, "jobs": names, "reason": why}]}
                       for t, s, at, runs, names, why in undone]}


def test_steps():
    plan = saved(("t.a", "11", 5, ["r1"], ["load"], "bad load"), ("t.b", "12", 6, ["r1"], ["load"], "good load, on top of bad data"),
                 ("t.c", "13", 1, ["r2"], ["early"], "built from bad data"), ("t.c", "14", 9, [], [], "maintenance"),
                 ("t.a", "8141543197215993371", 7, ["r3"], ["load"], "good load, on top of bad data"))
    steps = cli.replay_steps(plan, {"load": "x", "early": "", "8141543197215993371": "y"})
    # one run that wrote two tables is one step, and one load can have its own command
    assert [(s["command"], s["tables"]) for s in steps] == [("", ["t.c"]), ("x", ["t.a", "t.b"]), ("y", ["t.a"])]
    with pytest.raises(cli.graph.Refused, match="unknown job -> t.a, snapshot 15"):
        cli.replay_steps(saved(("t.a", "15", 1, [], [], "unknown source, on top of bad data")), {"load": "x"})


def test_a_long_id_stays_exact(tmp_path):
    (tmp_path / "jobs.yaml").write_text("8141543197215993371: run it\n")
    assert cli.read_jobs(tmp_path / "jobs.yaml") == {"8141543197215993371": "run it"}


def test_plan_warns_when_a_job_also_wrote_elsewhere():
    from test_graph import job, plan, table

    # one app run wrote both `out` (from bad data) and `log` (not from it)
    events = [job(2, "raw", 2), job(3, "out", 31, [("raw", 2)], run="r"), job(3, "log", 41, run="q")]
    events = [[line.replace('"runId": "q"', '"runId": "q", "facets": {"parent": {"run": {"runId": "r"}, "job": {"name": "app"}}}')
               for line in group] for group in events]
    result = plan([table("raw", (1, 1, "append"), (2, 2, "append")), table("out", (30, 1, "append"), (31, 3, "overwrite")),
                   table("log", (40, 1, "append"), (41, 3, "append"))], events, "raw", 2)
    assert any("also wrote log" in w for w in result["warnings"]), result["warnings"]
    json.dumps(result)
