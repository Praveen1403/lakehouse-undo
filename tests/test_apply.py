"""`apply` without a catalog: the recorded demo, with a fake server that answers the way a test wants."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_plan import recorded
from undo import catalog, cli
from undo.graph import Snapshot

EVENTS = str(Path(__file__).parent / "fixtures/events.jsonl")


def move(table, sid):
    """The head moves, and the catalog's log shows it."""
    table.log.append((table.log[-1][0] + 1, sid))
    table.current = sid


class World:
    """Ten tables. `commit` moves them, unless `answer` says something else happens."""

    def __init__(self):
        self.tables, _, _ = recorded()
        self.sent, self.answer, self.lands, self.broken_after = [], ("done", ""), True, False
        self.then = lambda: None  # what someone else does right after the commit

    def read(self):
        if self.broken_after and self.sent:
            raise ConnectionError
        return self.tables

    def commit(self, moves):
        self.sent.append(moves)
        if self.lands:
            for m in moves:
                move(self.tables[m["table"]], int(m["restore_snapshot"]))
        self.then()
        return self.answer

    def heads(self):
        return {n: t.current for n, t in self.tables.items()}


@pytest.fixture
def world(monkeypatch, tmp_path):
    w = World()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(catalog, "read_tables", w.read)
    monkeypatch.setattr(catalog, "commit", w.commit)
    assert undo(monkeypatch, "plan", "demo.raw_orders", str(w.tables["demo.raw_orders"].current)) == 0
    return w


def undo(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["undo", *args, "--events", EVENTS])
    with pytest.raises(SystemExit) as stop:
        cli.main()
    return stop.value.code


def edit(change):
    saved = json.loads(Path("plan.json").read_text())
    change(saved)
    Path("plan.json").write_text(json.dumps(saved))


def test_moves_exactly_the_eight_tables_in_one_commit(world, monkeypatch, capsys):
    before = world.heads()
    assert undo(monkeypatch, "apply", "plan.json") == 0
    assert len(world.sent) == 1 and len(world.sent[0]) == 8
    changed = {n for n, head in world.heads().items() if head != before[n]}
    assert changed == {n for n in before if n not in ("demo.web_visits", "demo.staff")}
    assert Path("plan.json").exists()  # replay needs it
    assert undo(monkeypatch, "apply", "plan.json") == 0
    assert "Already applied" in capsys.readouterr().out and len(world.sent) == 1


def test_a_changed_table_refuses_before_sending(world, monkeypatch):
    table = world.tables["demo.kpi_report"]
    table.snapshots[7] = Snapshot(7, table.current, max(s.ts for s in table.snapshots.values()) + 1)
    table.current = 7
    assert "changed since the plan was made: demo.kpi_report" in undo(monkeypatch, "apply", "plan.json")
    del world.tables["demo.kpi_report"]
    assert "demo.kpi_report" in undo(monkeypatch, "apply", "plan.json")
    assert not world.sent


def test_another_table_with_the_same_name_refuses(world, monkeypatch):
    world.tables["demo.kpi_report"].uuid = "new"
    assert "a new plan would differ for: demo.kpi_report" in undo(monkeypatch, "apply", "plan.json")
    assert not world.sent


def test_a_plan_with_a_table_left_out_refuses(world, monkeypatch):
    edit(lambda p: p["tables"].pop())
    assert "a new plan would differ" in undo(monkeypatch, "apply", "plan.json")
    assert not world.sent


def test_an_expired_restore_point_refuses(world, monkeypatch):
    table = world.tables["demo.staff"]  # not in the plan: no effect
    del table.snapshots[next(iter(table.snapshots))]
    table = world.tables["demo.raw_orders"]
    restore = table.snapshots[table.current].parent
    del table.snapshots[restore]
    assert "no longer safe" in undo(monkeypatch, "apply", "plan.json")
    assert not world.sent


@pytest.mark.parametrize("change", [
    lambda p: p.update(format=2), lambda p: p.update(tables=[]), lambda p: p.update(refusals=["no"]), lambda p: p.pop("bad"),
    lambda p: p["tables"].append(p["tables"][0]), lambda p: p["tables"][0].update(restore_snapshot=None),
    lambda p: p["tables"][0].update(expected_snapshot=1.5e18), lambda p: p["tables"][0].update(restore_snapshot="x"),
    lambda p: p["catalog"].update(uri="http://other")])
def test_a_damaged_or_foreign_plan_refuses(world, monkeypatch, change):
    edit(change)
    assert undo(monkeypatch, "apply", "plan.json").startswith("REFUSED")
    assert not world.sent


def test_no_plan_or_not_json(world, monkeypatch):
    assert "no nothing.json" in undo(monkeypatch, "apply", "nothing.json")
    Path("plan.json").write_text("[]")
    assert undo(monkeypatch, "apply", "plan.json").startswith("REFUSED")


def test_rejected_changes_nothing(world, monkeypatch):
    world.answer, world.lands = ("rejected", "HTTP 409"), False
    assert "nothing was changed" in undo(monkeypatch, "apply", "plan.json")


@pytest.mark.parametrize("answer", [("unknown", "ReadTimeout"), ("rejected", "HTTP 409")])
def test_a_lost_answer_after_it_landed_is_found_out(world, monkeypatch, answer, capsys):
    world.answer = answer
    assert undo(monkeypatch, "apply", "plan.json") == 0
    assert "Rolled back 8 table(s)" in capsys.readouterr().out and len(world.sent) == 1


@pytest.mark.parametrize("broken", [False, True])
def test_a_lost_answer_that_did_not_land_is_unknown(world, monkeypatch, broken, capsys):
    world.answer, world.lands, world.broken_after = ("unknown", "ReadTimeout"), False, broken
    assert undo(monkeypatch, "apply", "plan.json") == 2
    assert "UNKNOWN" in capsys.readouterr().out and len(world.sent) == 1


@pytest.mark.parametrize("answer", [("unknown", "ReadTimeout"), ("rejected", "HTTP 409")])
def test_a_lost_answer_is_found_out_even_if_a_table_moved_again(world, monkeypatch, answer, capsys):
    world.answer, world.then = answer, lambda: move(world.tables["demo.kpi_report"], 77)
    assert undo(monkeypatch, "apply", "plan.json") == 0
    assert "Rolled back 8 table(s)" in capsys.readouterr().out
    assert undo(monkeypatch, "apply", "plan.json") == 0
    out = capsys.readouterr().out
    assert "Already applied" in out and "changed again since: demo.kpi_report" in out and len(world.sent) == 1


def test_the_plan_is_kept_before_the_commit(world, monkeypatch):
    world.then = lambda: found.extend(Path().glob("plan-*.applied.json"))
    found = []
    undo(monkeypatch, "apply", "plan.json")
    assert len(found) == 1


def test_a_plan_undone_by_hand_can_be_applied_again(world, monkeypatch):
    heads = world.heads()
    assert undo(monkeypatch, "apply", "plan.json") == 0
    for name, sid in heads.items():
        move(world.tables[name], sid)
    assert undo(monkeypatch, "apply", "plan.json") == 0 and len(world.sent) == 2


def test_a_job_that_started_reading_bad_data_after_the_plan_refuses(world, monkeypatch, tmp_path):
    from test_graph import dataset

    bad = dataset("demo.raw_orders", world.tables["demo.raw_orders"].current)
    late = {"eventTime": "2099-01-01T00:00:00Z", "eventType": "START", "run": {"runId": "late"}, "job": {"name": "late_job"}, "inputs": [bad]}
    more = tmp_path / "events.jsonl"
    more.write_text(Path(EVENTS).read_text().rstrip("\n") + "\n" + json.dumps(late) + "\n")
    monkeypatch.setattr("test_apply.EVENTS", str(more))
    assert "late_job" in undo(monkeypatch, "apply", "plan.json") and not world.sent
    assert undo(monkeypatch, "plan", "demo.raw_orders", str(world.tables["demo.raw_orders"].current)) == 0  # the new plan shows it
    assert undo(monkeypatch, "apply", "plan.json") == 0


def test_bad_data_left_behind_is_reported_every_time(world, monkeypatch, capsys):
    real = cli.graph.make_plan

    def left(*args):  # another job copied it just before the commit
        return real(*args) | ({"refusals": ["demo.staff may hold bad data"]} if world.sent else {})

    monkeypatch.setattr(cli.graph, "make_plan", left)
    for words in ("Rolled back", "Already applied"):
        assert undo(monkeypatch, "apply", "plan.json") == 1
        out = capsys.readouterr().out
        assert words in out and "BUT bad data" in out and "demo.staff" in out


def test_a_failed_check_afterwards_does_not_say_nothing_changed(world, monkeypatch, capsys):
    world.broken_after = True
    assert undo(monkeypatch, "apply", "plan.json") == 1
    assert "are rolled back, but the last check failed" in capsys.readouterr().out


def test_a_table_as_the_catalog_sends_it():
    def snapshot(sid, parent, summary):
        return SimpleNamespace(snapshot_id=sid, parent_snapshot_id=parent, timestamp_ms=sid, sequence_number=sid, schema_id=0, summary=summary)

    summary = SimpleNamespace(operation=SimpleNamespace(value="append"), additional_properties={"added-records": "5"})
    meta = SimpleNamespace(snapshots=[snapshot(1, None, summary), snapshot(2, 1, None)], table_uuid="u", current_snapshot_id=2, current_schema_id=0,
                           snapshot_log=[SimpleNamespace(timestamp_ms=1, snapshot_id=1)], refs={"main": SimpleNamespace(snapshot_id=2)})
    table = catalog._table("a.t", meta)
    assert (table.name, table.uuid, table.current, table.log, table.refs) == ("a.t", "u", 2, [(1, 1)], {"main": 2})
    assert table.snapshots[2].parent == 1 and table.snapshots[1].count("added-records") == 5
    assert (table.snapshots[1].op, table.snapshots[2].op) == ("append", "overwrite")  # unknown: never trusted


def test_the_request_itself(monkeypatch):
    """Exact IDs, both requirements, the ref's own settings kept, one POST, no redirect."""
    main = SimpleNamespace(max_ref_age_ms=None, max_snapshot_age_ms=5, min_snapshots_to_keep=3)
    posts = []

    def post(url, **kw):
        posts.append((url, kw))
        return SimpleNamespace(status_code=code, text="why")

    fake = SimpleNamespace(load_table=lambda name: SimpleNamespace(metadata=SimpleNamespace(refs={"main": main})),
                           url=lambda path: path, _session=SimpleNamespace(post=post))
    monkeypatch.setattr(catalog, "_open", lambda: (fake, {"a.b.t": ("a", "b", "t")}))
    big, uuid = 8141543197215993371, "01a2a88f-9827-764f-8b57-c071d70bd6de"
    move = {"table": "a.b.t", "uuid": uuid, "expected_snapshot": str(big), "restore_snapshot": str(big - 2)}
    for code, state in ((204, "done"), (409, "rejected"), (408, "unknown"), (500, "unknown"), (302, "unknown")):
        assert catalog.commit([move])[0] == state
    assert posts[0][0] == "transactions/commit" and posts[0][1]["allow_redirects"] is False and posts[0][1]["timeout"]
    [change] = json.loads(posts[0][1]["data"])["table-changes"]
    assert change["identifier"] == {"namespace": ["a", "b"], "name": "t"}
    assert {"type": "assert-table-uuid", "uuid": uuid} in change["requirements"]
    assert {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": big} in change["requirements"]
    assert change["updates"] == [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": big - 2,
                                  "max-snapshot-age-ms": 5, "min-snapshots-to-keep": 3}]
