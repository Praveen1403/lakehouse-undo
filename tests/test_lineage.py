"""Recorded snapshots must match the catalog's own history.

Needs the stack up after `make demo` (and optionally `make break`).
The expected side comes from the catalog, never from the events.
"""

import json
import os
from collections import defaultdict
from pathlib import Path

from pyiceberg.catalog import load_catalog

EVENTS = Path(__file__).parent.parent / "events" / "events.jsonl"
URI = os.environ.get("CATALOG_URI", "http://localhost:8181/catalog")

# table -> tables its job reads
READS = {
    "raw_orders": set(),
    "clean_orders": {"raw_orders"},
    "customer_totals": {"clean_orders"},
    "daily_sales": {"clean_orders"},
    "product_sales": {"clean_orders"},
    "top_customers": {"customer_totals"},
    "sales_summary": {"daily_sales", "product_sales"},
    "kpi_report": {"sales_summary"},
    "web_visits": set(),
    "staff": set(),
}


def history():
    """table -> its snapshots, oldest first, as the catalog has them."""
    catalog = load_catalog("lake", type="rest", uri=URI, warehouse="demo")
    return {
        t: sorted(catalog.load_table(f"demo.{t}").metadata.snapshots, key=lambda s: s.sequence_number)
        for t in READS
    }


def table_of(dataset):
    """'demo.raw_orders' -> 'raw_orders', from the symlink the agent records."""
    names = [i["name"] for i in dataset["facets"].get("symlinks", {}).get("identifiers", [])]
    found = {n.split(".")[-1] for n in names if n.split(".")[-1] in READS}
    assert len(found) == 1, f"cannot name dataset {dataset['namespace']} {dataset['name']}: {names}"
    return found.pop()


def version_of(dataset):
    return dataset["facets"].get("version", {}).get("datasetVersion")


def runs():
    """runId -> (inputs, outputs) as {table: set of snapshot ids}, merged over the run's events."""
    found = defaultdict(lambda: (defaultdict(set), defaultdict(set)))
    for line in EVENTS.read_text().splitlines():
        event = json.loads(line)
        inputs, outputs = found[event["run"]["runId"]]
        for side, key in ((inputs, "inputs"), (outputs, "outputs")):
            for dataset in event.get(key) or []:
                if event["eventType"] == "COMPLETE":
                    side[table_of(dataset)].add(version_of(dataset))
    return [(i, o) for i, o in found.values() if o]


def test_recorded_snapshots_match_table_history():
    real = history()
    by_id = {str(s.snapshot_id): (t, s) for t, snaps in real.items() for s in snaps}
    written = set()

    for inputs, outputs in runs():
        assert len(outputs) == 1, f"one job writes one table: {dict(outputs)}"
        [(table, versions)] = outputs.items()
        # CTAS is reported as two runs, and one of them can lack the version
        versions = versions - {None}
        if not versions:
            continue
        assert len(versions) == 1, f"{table}: one run, one new snapshot: {versions}"
        [version] = versions
        assert version in by_id and by_id[version][0] == table, f"{table}: {version} is not its snapshot"
        snapshot = by_id[version][1]
        written.add(version)

        assert set(inputs) == READS[table], f"{table} read {set(inputs)}"
        for source, seen in inputs.items():
            # what the source really held when this snapshot was committed
            current = [s for s in real[source] if s.timestamp_ms <= snapshot.timestamp_ms][-1]
            assert seen == {str(current.snapshot_id)}, f"{table} <- {source}: {seen} != {current.snapshot_id}"

    # every real snapshot is recorded as some run's output
    assert written == set(by_id)
    assert all(len(snaps) >= 2 for snaps in real.values()), "need history to tell old from new"
