"""The graph on small hand-written events. Each expected result was worked out by hand first.

A time step is ten minutes. A job at step t starts just before t, commits at t and reports just after.
`want` is {affected table: snapshot to go back to}.
"""

import json
from datetime import UTC, datetime

import pytest

from undo.graph import Refused, Snapshot, Table, make_plan, read_events

STEP = 600_000
FULL = {"added-data-files": "1", "total-data-files": "1", "total-delete-files": "0", "total-records": "5"}
PART = {**FULL, "total-data-files": "2"}
BIG = 8141543197215993371  # a float would turn it into ...992832


def table(name, *snaps, **extra):
    """snaps: (id, step, operation[, summary]), oldest first, each on top of the one before."""
    made, parent = {}, None
    for seq, (sid, step, op, *summary) in enumerate(snaps, 1):
        made[sid] = Snapshot(sid, parent, round(step * STEP), op, seq, 0, summary[0] if summary else FULL)
        parent = sid
    return Table(name, f"uuid-{name}", parent, made, [(s.ts, s.id) for s in made.values()], schema=0, **extra)


def dataset(name, sid, iceberg=True):
    facets = {"symlinks": {"identifiers": [{"namespace": "x", "name": name, "type": "TABLE"}]},
              "storage": {"storageLayer": "iceberg" if iceberg else "file"}}
    if sid is not None:
        facets["version"] = {"datasetVersion": str(sid)}
    return {"namespace": "s3://w", "name": name.replace(".", "/"), "facets": facets}


def event(kind, run, ms, job, reads=(), writes=()):
    return json.dumps({"eventTime": datetime.fromtimestamp(ms / 1000, UTC).isoformat(), "eventType": kind, "run": {"runId": run},
                       "job": {"namespace": "n", "name": job}, "inputs": list(reads), "outputs": list(writes)})


def job(step, out, sid, reads=(), node="overwrite_by_expression", start=None, run=None):
    """One run's START and COMPLETE. reads: (table, snapshot) pairs."""
    run, name = run or f"run-{out}-{sid}", f"job_{out}.{node}.x"
    ins = [dataset(*r) for r in reads]
    return [event("START", run, (step if start is None else start) * STEP - 5000, name, ins),
            event("COMPLETE", run, step * STEP + 500, name, ins, [dataset(out, sid)])]


def plan(tables, events, bad, sid):
    runs, broken = read_events(line for e in events for line in (e if isinstance(e, list) else [e]))
    return make_plan({t.name: t for t in tables}, runs, bad, sid, broken)


def got(result):
    assert not result["refusals"], result["refusals"]
    return {t["table"]: int(t["restore_snapshot"]) for t in result["tables"]}


# raw: 1 good, 2 bad. Everything else is rebuilt in full from what it reads.
RAW = table("raw", (1, 1, "append"), (2, 10, "append"))
RAW_JOBS = [job(1, "raw", 1, node="append_data"), job(10, "raw", 2, node="append_data")]


def test_diamond_and_two_paths_into_one_table():
    # raw -> a, b -> c, and raw -> c directly. "other" reads nothing bad.
    tables = [RAW, table("a", (11, 2, "overwrite"), (12, 11, "overwrite")), table("b", (21, 2, "overwrite"), (22, 11, "overwrite")),
              table("c", (31, 3, "overwrite"), (32, 12, "overwrite")), table("other", (41, 3, "overwrite"), (42, 12, "overwrite"))]
    events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(2, "b", 21, [("raw", 1)]), job(3, "c", 31, [("a", 11), ("b", 21), ("raw", 1)]),
                         job(11, "a", 12, [("raw", 2)]), job(11, "b", 22, [("raw", 2)]), job(12, "c", 32, [("a", 12), ("b", 22), ("raw", 2)]),
                         job(3, "other", 41), job(12, "other", 42)]
    result = plan(tables, events, "raw", 2)
    assert got(result) == {"raw": 1, "a": 11, "b": 21, "c": 31}
    c = result["tables"][-1]
    assert [p["table"] for p in c["path"]] == ["raw", "c"]  # the shortest path
    assert c["undone"][0]["read_bad"] == ["a", "b", "raw"]
    assert result["warnings"] == []
    # From b, only b and c.
    assert got(plan(tables, events, "b", 22)) == {"b": 21, "c": 31}


def test_cycle_and_self_reading_table():
    # a and b read each other; b also reads itself, and its event names its own new snapshot.
    tables = [table("a", (1, 1, "overwrite"), (2, 10, "overwrite"), (3, 12, "overwrite")),
              table("b", (11, 2, "overwrite"), (12, 11, "overwrite"), (13, 13, "overwrite"))]
    events = [job(1, "a", 1), job(2, "b", 11, [("a", 1)]), job(10, "a", 2), job(11, "b", 12, [("a", 2)]),
              job(12, "a", 3, [("b", 12)]), job(13, "b", 13, [("b", 13)])]
    assert got(plan(tables, events, "a", 2)) == {"a": 1, "b": 11}
    # From a's last snapshot nothing else follows: b@13 reads only itself, and b@12 is older.
    assert got(plan(tables, events, "a", 3)) == {"a": 2}


def test_append_after_the_bad_load_is_kept_bad_and_listed_as_lost():
    # raw@3 is a good append on top of raw@2, so a, built from raw@3, is bad too.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 11, "append", PART))
    a = table("a", (11, 2, "overwrite"), (12, 12, "overwrite"))
    result = plan([raw, a], RAW_JOBS + [job(11, "raw", 3, node="append_data"), job(2, "a", 11, [("raw", 1)]), job(12, "a", 12, [("raw", 3)])], "raw", 2)
    assert got(result) == {"raw": 1, "a": 11}
    assert [(s["snapshot"], s["reason"]) for s in result["tables"][0]["undone"]] == [("2", "bad load"), ("3", "good load, on top of bad data")]


def test_full_overwrite_after_the_bad_load_ends_it():
    # raw@3 replaces everything. a was rebuilt from it: clean. b was not: still bad.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite"))
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"), (13, 13, "overwrite"))
    b = table("b", (21, 2, "overwrite"), (22, 11, "overwrite"))
    events = RAW_JOBS + [job(12, "raw", 3), job(2, "a", 11, [("raw", 1)]), job(11, "a", 12, [("raw", 2)]), job(13, "a", 13, [("raw", 3)]),
                         job(2, "b", 21, [("raw", 1)]), job(11, "b", 22, [("raw", 2)])]
    result = plan([raw, a, b], events, "raw", 2)
    assert got(result) == {"b": 21}
    assert result["clean_now"] == ["a", "raw"]


@pytest.mark.parametrize("node, summary", [("overwrite_by_expression", PART), ("replace_data", FULL), ("overwrite_by_expression", {})])
def test_overwrite_that_may_keep_old_rows_is_undone_with_a_warning(node, summary):
    # Some files stayed; or a MERGE rewrote every file but copied rows; or the counts are missing.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite", summary))
    result = plan([raw], RAW_JOBS + [job(12, "raw", 3, node=node)], "raw", 2)
    assert got(result) == {"raw": 1}
    assert "only some rows" in result["warnings"][0]


def test_full_overwrite_that_read_its_own_bad_rows_stays_bad():
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite"))
    assert got(plan([raw], RAW_JOBS + [job(12, "raw", 3, [("raw", 2)])], "raw", 2)) == {"raw": 1}


def test_self_reading_job_that_raced_a_full_overwrite_is_refused():
    # raw@4 opened raw while it was still the bad raw@2, then landed on top of the clean raw@3.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite"), (4, 13, "append", PART))
    events = RAW_JOBS + [job(12, "raw", 3), job(13, "raw", 4, [("raw", 3)], node="append_data", start=11)]
    result = plan([raw], events, "raw", 2)
    assert any("its own table changed" in line for line in result["refusals"])
    # Opened after the overwrite: clean.
    events = RAW_JOBS + [job(12, "raw", 3), job(13, "raw", 4, [("raw", 3)], node="append_data")]
    assert plan([raw], events, "raw", 2)["refusals"] == []


def test_two_bad_loads():
    # raw: 1 good, 2 bad, 3 good and full, 4 bad. a follows 2 only, b follows 4 only.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite"), (4, 14, "append", PART))
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    b = table("b", (21, 13, "overwrite"), (22, 15, "overwrite"))
    events = RAW_JOBS + [job(12, "raw", 3), job(14, "raw", 4, node="append_data"), job(2, "a", 11, [("raw", 1)]), job(11, "a", 12, [("raw", 2)]),
                         job(13, "b", 21, [("raw", 3)]), job(15, "b", 22, [("raw", 4)])]
    assert got(plan([raw, a, b], events, "raw", 2)) == {"a": 11}
    assert got(plan([raw, a, b], events, "raw", 4)) == {"raw": 3, "b": 21}


def test_restore_point_is_the_last_clean_one_not_the_first():
    # a: 11 clean, 12 bad, 13 clean and full, 14 bad again -> back to 13.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"))
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"), (13, 12, "overwrite"), (14, 13, "overwrite"))
    events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(11, "a", 12, [("raw", 2)]), job(12, "a", 13), job(13, "a", 14, [("raw", 2)])]
    assert got(plan([raw, a], events, "raw", 2)) == {"raw": 1, "a": 13}


def test_no_restore_point_refuses():
    created = table("a", (11, 11, "append"))
    result = plan([RAW, created], RAW_JOBS + [job(11, "a", 11, [("raw", 2)])], "raw", 2)
    assert "created from bad data" in result["refusals"][0]


def test_replaced_table_goes_back_through_the_log():
    # CREATE OR REPLACE writes a snapshot with no parent; the one before is only in the log.
    a = table("a", (11, 2, "append"), (12, 11, "append"))
    a.snapshots[12].parent, a.snapshots[12].schema, a.schema = None, 1, 1
    result = plan([RAW, a], RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(11, "a", 12, [("raw", 2)])], "raw", 2)
    assert got(result) == {"raw": 1, "a": 11}
    assert "columns changed" in result["warnings"][0]


def test_expired_restore_point_refuses():
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    del a.snapshots[11]
    a.log = a.log[1:]
    events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(11, "a", 12, [("raw", 2)])]
    assert "(11) has expired" in plan([RAW, a], events, "raw", 2)["refusals"][0]
    with pytest.raises(Refused, match="expired"):
        plan([RAW, a], events, "a", 11)


def test_a_table_already_rolled_back_is_clean():
    raw = table("raw", (1, 1, "append"), (2, 10, "append"))
    raw.current = 1
    raw.log.append((11 * STEP, 1))
    result = plan([raw], RAW_JOBS, "raw", 2)
    assert got(result) == {} and result["clean_now"] == ["raw"]


@pytest.mark.parametrize("step, refuses", [(5, False), (11, True)])
def test_snapshot_without_an_event(step, refuses):
    # Older than the bad load: only a warning. Newer: it may have read it, so no plan. c, built from it, too.
    a = table("a", (11, 2, "overwrite"), (12, step, "overwrite"))
    c = table("c", (31, 3, "overwrite"), (32, step + 1, "overwrite"))
    events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(3, "c", 31, [("a", 11)]), job(step + 1, "c", 32, [("a", 12)])]
    result = plan([RAW, a, c], events, "raw", 2)
    assert "a: no usable lineage for 1 snapshot(s)" in result["warnings"][0] and "12" in result["warnings"][0]
    assert [r.split()[0] for r in result["refusals"]] == (["a", "c"] if refuses else [])


def test_missing_event_that_hides_nothing_only_warns():
    # Compaction needs no event. An append with none, on top of bad data, is undone anyway.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 11, "replace"), (4, 12, "append", PART))
    result = plan([raw], RAW_JOBS, "raw", 2)
    assert got(result) == {"raw": 1}
    assert [s["reason"] for s in result["tables"][0]["undone"]] == ["bad load", "maintenance", "unknown source, on top of bad data"]
    assert len(result["warnings"]) == 1


def test_input_changed_while_the_job_ran():
    # The app started at step 9, raw@2 landed at 10, a committed at 11: it may have read 1 or 2, whatever the event says.
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    first = job(2, "a", 11, [("raw", 1)])
    result = plan([RAW, a], RAW_JOBS + [first, job(11, "a", 12, [("raw", 1)], start=9)], "raw", 2)
    assert "a may hold bad data" in result["refusals"][0] and "changed while the job ran" in result["refusals"][0]
    result = plan([RAW, a], RAW_JOBS + [first, job(11, "a", 12, [("raw", 2)], start=9)], "raw", 2)
    assert got(result) == {"raw": 1, "a": 11}
    assert "may have read good data" in result["warnings"][0]


def test_input_without_a_version_refuses_only_if_bad_was_there_to_read():
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    events = RAW_JOBS + [job(2, "a", 11, [("raw", None)]), job(11, "a", 12, [("raw", None)])]
    result = plan([RAW, a], events, "raw", 2)
    assert len(result["refusals"]) == 1 and "does not say which snapshot" in result["refusals"][0]


def test_messy_event_stream():
    # Everything twice and backwards, a CTAS seen as two runs, a failed run, a run still going, broken lines.
    a = table("a", (11, 2, "append"), (12, 11, "overwrite"))
    twin = [event("START", "t", 2 * STEP - 900, "job_a.append_data.x", [dataset("raw", 1)], [dataset("a", None)]),
            event("RUNNING", "t", 2 * STEP - 800, "job_a.append_data.x", [], [dataset("a", None)]),
            event("COMPLETE", "t", 2 * STEP + 100, "job_a.append_data.x", [], [dataset("a", None)])]
    failed = [event("START", "f", 12 * STEP, "job_f.append_data.x", [dataset("raw", 2)]),
              event("FAIL", "f", 12 * STEP + 9, "job_f.append_data.x", [dataset("raw", 2)], [dataset("a", 12), dataset("other", 41)])]
    going = event("START", "g", 13 * STEP, "job_g.append_data.x", [dataset("raw", 2)])
    other = table("other", (41, 3, "overwrite"))
    events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)], node="atomic_create_table_as_select"), twin, job(11, "a", 12, [("raw", 2)]),
                         job(3, "other", 41), failed, going]
    lines = [line for e in events for line in (e if isinstance(e, list) else [e])]
    lines = (lines * 2)[::-1] + ["{broken", "[]", "7", '{"eventTime": "x"}', ""]
    result = plan([RAW, a, other], lines, "raw", 2)
    assert got(result) == {"raw": 1, "a": 11}
    assert any("4 unreadable" in w for w in result["warnings"])
    assert any("job_g" in w and "never reported an end" in w for w in result["warnings"])
    assert not any("job_f" in line for line in result["warnings"] + result["not_covered"])


def test_renamed_and_dropped_tables():
    # Events say "old", the catalog says "new". "gone" was dropped, but c was built through it.
    new, c = table("new", (11, 2, "overwrite"), (12, 11, "overwrite")), table("c", (31, 3, "overwrite"), (32, 13, "overwrite"))
    events = RAW_JOBS + [job(2, "old", 11, [("raw", 1)]), job(11, "old", 12, [("raw", 2)]), job(12, "gone", 51, [("old", 12)]),
                         job(3, "c", 31), job(13, "c", 32, [("gone", 51)])]
    result = plan([RAW, new, c], events, "raw", 2)
    assert got(result) == {"raw": 1, "new": 11, "c": 31}
    assert any(line.startswith("gone: ") for line in result["not_covered"])


def test_data_that_leaves_and_comes_back_through_a_file():
    # raw@2 -> a file -> a. A file has no versions, so the link is possible, not certain.
    out = event("COMPLETE", "x", 11 * STEP, "export.save.x", [dataset("raw", 2)], [dataset("file", None, iceberg=False)])
    back = [event("START", "y", 12 * STEP - 9, "job_a.overwrite_by_expression.x"),
            event("COMPLETE", "y", 12 * STEP + 9, "job_a.overwrite_by_expression.x", [dataset("file", None, iceberg=False)], [dataset("a", 12)])]
    a = table("a", (11, 2, "overwrite"), (12, 12, "overwrite"))
    result = plan([RAW, a], RAW_JOBS + [job(2, "a", 11), out, back], "raw", 2)
    assert "a may hold bad data" in result["refusals"][0]
    assert any("copied bad data from raw" in line for line in result["not_covered"])


def test_job_that_wrote_nothing_does_not_taint_the_old_snapshot():
    # a@11 landed 30 seconds before raw@2. The run at step 12 read raw@2 but committed nothing, so its event names a@11.
    a = table("a", (11, 9.95, "overwrite"))
    events = RAW_JOBS + [job(9.95, "a", 11, [("raw", 1)]), job(12, "a", 11, [("raw", 2)], run="noop")]
    assert got(plan([RAW, a], events, "raw", 2)) == {"raw": 1}


def test_branch_that_holds_bad_data_is_reported():
    result = plan([table("raw", (1, 1, "append"), (2, 10, "append"), refs={"main": 2, "audit": 2})], RAW_JOBS, "raw", 2)
    assert "branch or tag 'audit'" in result["not_covered"][0]


def test_ids_stay_exact():
    raw = table("raw", (BIG - 1, 1, "append"), (BIG, 10, "append"))
    result = plan([raw], [job(1, "raw", BIG - 1), job(10, "raw", BIG)], "raw", BIG)
    entry = json.loads(json.dumps(result))["tables"][0]
    assert (entry["restore_snapshot"], entry["expected_snapshot"]) == (str(BIG - 1), str(BIG))
    # A version written as a float is unusable, not rounded.
    runs, _ = read_events([json.dumps({"eventTime": "2026-01-01T00:00:00.5Z", "eventType": "COMPLETE", "run": {"runId": "r"}, "job": {"name": "j"},
                                       "outputs": [{"namespace": "n", "name": "t", "facets": {"version": {"datasetVersion": float(BIG)}, "storage": {"storageLayer": "iceberg"}}}]})])
    assert runs["r"].outputs == {("t", None, True)}


def child(events, parent):
    """The same events, as the work of one Spark app."""
    facet = {"parent": {"run": {"runId": parent}, "job": {"name": parent}}}
    return [json.dumps(e | {"run": e["run"] | {"facets": facet}}) for e in map(json.loads, events)]


def test_bad_data_carried_in_the_memory_of_an_app_refuses():
    # One app reads raw@2 into Python and writes `a` from there. The write names no input.
    a = table("a", (11, 2, "overwrite"), (12, 12, "overwrite"))
    look = [event("START", "look", 11 * STEP, "look.x", [dataset("raw", 2)])]
    events = RAW_JOBS + [job(2, "a", 11)]
    result = plan([RAW, a], events + [child(look, "app"), child(job(12, "a", 12), "app")], "raw", 2)
    assert "a may hold bad data" in result["refusals"][0] and "same app" in result["refusals"][0]
    # Another app, or a look that came later: not connected.
    assert got(plan([RAW, a], events + [child(look, "other"), child(job(12, "a", 12), "app")], "raw", 2)) == {"raw": 1}
    late = [event("START", "look", 13 * STEP, "look.x", [dataset("raw", 2)])]
    assert got(plan([RAW, a], events + [child(late, "app"), child(job(12, "a", 12), "app")], "raw", 2)) == {"raw": 1}


def test_a_lost_start_event_refuses():
    # Only START named the input, and it is missing.
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    result = plan([RAW, a], RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(11, "a", 12)[1:]], "raw", 2)
    assert "a may hold bad data" in result["refusals"][0]


def test_tables_built_from_a_partly_repaired_table_are_named():
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite", PART))
    a = table("a", (11, 2, "overwrite"), (12, 13, "overwrite"))
    result = plan([raw, a], RAW_JOBS + [job(12, "raw", 3), job(2, "a", 11, [("raw", 1)]), job(13, "a", 12, [("raw", 3)])], "raw", 2)
    assert got(result) == {"raw": 1, "a": 11}
    assert "only some rows" in result["warnings"][0] and "everything built from it: a" in result["warnings"][0]


def test_a_good_write_of_the_same_app_run_is_warned_about():
    # One app appended raw@2 (good), then raw@3 (bad). Running it again loads the good rows twice.
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 11, "append", PART))
    events = [job(1, "raw", 1, node="append_data"), child(job(10, "raw", 2, node="append_data"), "app"), child(job(11, "raw", 3, node="append_data"), "app")]
    result = plan([raw], events, "raw", 3)
    assert got(result) == {"raw": 2}
    assert any("app also wrote raw" in w and "not rolled back" in w for w in result["warnings"])


def test_a_restore_point_that_may_be_bad_refuses():
    # a@12 has no event and may have read raw@2; a@13 surely did.
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"), (13, 12, "overwrite"))
    result = plan([RAW, a], RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(12, "a", 13, [("raw", 2)])], "raw", 2)
    assert any("restore point 12 may hold bad data" in r for r in result["refusals"])


def test_an_app_may_have_opened_its_input_when_it_started():
    # The write began at step 11, after raw@2 landed, but its app has run since step 9.
    a = table("a", (11, 2, "overwrite"), (12, 11, "overwrite"))
    app = event("START", "app", 9 * STEP, "app")
    write = child(job(11, "a", 12, [("raw", 2)]), "app")
    result = plan([RAW, a], RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), app, write], "raw", 2)
    assert "may have read good data" in result["warnings"][0]


def test_clocks_that_disagree():
    # By the clocks, a@12 was written before raw@2, which its event names. Within a minute that is only a doubt.
    for early, refuses in ((0.05, True), (0.2, False)):
        a = table("a", (11, 2, "overwrite"), (12, 10 - early, "overwrite"))
        events = RAW_JOBS + [job(2, "a", 11, [("raw", 1)]), job(10 - early, "a", 12, [("raw", 2)])]
        assert bool(plan([RAW, a], events, "raw", 2)["refusals"]) == refuses


def test_full_overwrite_with_delete_files_left_is_not_trusted():
    raw = table("raw", (1, 1, "append"), (2, 10, "append"), (3, 12, "overwrite", {**FULL, "total-delete-files": "1"}))
    assert got(plan([raw], RAW_JOBS + [job(12, "raw", 3)], "raw", 2)) == {"raw": 1}


def test_wrong_table_or_snapshot_refuses():
    with pytest.raises(Refused, match="no table nope"):
        plan([RAW], RAW_JOBS, "nope", 2)
    with pytest.raises(Refused, match="not a snapshot of raw"):
        plan([RAW], RAW_JOBS, "raw", 99)
