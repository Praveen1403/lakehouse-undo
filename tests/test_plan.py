"""`plan` on the recorded events of the 10-table demo, then on the running stack."""

import json
import sys
from pathlib import Path

import pytest

from undo import catalog, cli
from undo.graph import Snapshot, Table, make_plan, read_events

ROOT = Path(__file__).parent.parent
FULL = {"added-data-files": "1", "total-data-files": "1", "total-delete-files": "0"}
AFTER = {  # bad table -> what must be listed: itself and every table built from it
    "raw_orders": {"raw_orders", "clean_orders", "customer_totals", "daily_sales", "product_sales", "top_customers", "sales_summary", "kpi_report"},
    "customer_totals": {"customer_totals", "top_customers"},
    "daily_sales": {"daily_sales", "sales_summary", "kpi_report"},
    "kpi_report": {"kpi_report"},
    "staff": {"staff"},
}


def recorded():
    """The fixture has no catalog, so rebuild each table's history from its own COMPLETE events."""
    lines = (ROOT / "tests/fixtures/events.jsonl").read_text().splitlines()
    tables = {}
    for event in map(json.loads, lines):
        for out in event.get("outputs") or []:
            version = out["facets"].get("version")
            if event["eventType"] != "COMPLETE" or not version:
                continue
            name = out["facets"]["symlinks"]["identifiers"][0]["name"]
            table = tables.setdefault(name, Table(name, f"uuid-{name}", None, {}, []))
            sid = int(version["datasetVersion"])
            if sid in table.snapshots:
                continue
            ts = cli.graph._millis(event["eventTime"]) - 1
            op = "overwrite" if "overwrite_by_expression" in event["job"]["name"] else "append"
            table.snapshots[sid] = Snapshot(sid, table.current, ts, op, len(table.snapshots) + 1, None, FULL)
            table.log.append((ts, sid))
            table.current = sid
    runs, broken = read_events(lines)
    return tables, runs, broken


@pytest.mark.parametrize("bad", AFTER)
def test_plan_on_recorded_events(bad):
    tables, runs, broken = recorded()
    assert len(tables) == 10 and not broken
    result = make_plan(tables, runs, f"demo.{bad}", tables[f"demo.{bad}"].current)
    assert result["refusals"] == [] and result["warnings"] == []
    assert {t["table"] for t in result["tables"]} == {f"demo.{t}" for t in AFTER[bad]}
    for t in result["tables"]:
        assert int(t["restore_snapshot"]) == list(tables[t["table"]].snapshots)[-2]


def test_cli_writes_a_plan_only_when_safe(monkeypatch, tmp_path, capsys):
    tables, _, _ = recorded()
    bad = tables["demo.raw_orders"].current
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(catalog, "read_tables", lambda: tables)

    def run(sid):
        monkeypatch.setattr(sys, "argv", ["undo", "plan", "demo.raw_orders", str(sid), "--events", str(ROOT / "tests/fixtures/events.jsonl")])
        with pytest.raises(SystemExit) as stop:
            cli.main()
        return stop.value.code

    assert run(bad) == 0
    saved = json.loads(Path("plan.json").read_text())
    assert len(saved["tables"]) == 8 and saved["bad"]["snapshot"] == str(bad)
    first = next(iter(tables["demo.raw_orders"].snapshots))  # every table was created from it
    assert run(first) == 1
    assert "created from bad data" in capsys.readouterr().out
    assert not Path("plan.json").exists()


@pytest.mark.parametrize("bad", ["raw_orders", "customer_totals"])
def test_plan_on_the_running_stack(bad):
    """Needs the stack up after `make demo`."""
    tables = catalog.read_tables()
    with open(ROOT / "events/events.jsonl") as file:
        runs, broken = read_events(file)
    result = make_plan(tables, runs, f"demo.{bad}", tables[f"demo.{bad}"].current, broken)
    assert result["refusals"] == [] and result["warnings"] == []
    assert {t["table"] for t in result["tables"]} == {f"demo.{t}" for t in AFTER[bad]}
    for t in result["tables"]:
        table = tables[t["table"]]
        assert t["expected_snapshot"] == str(table.current)
        assert int(t["restore_snapshot"]) == table.snapshots[table.current].parent
