"""The only file that talks to the Iceberg catalog. commit() is the only function that changes it."""

import os

from pyiceberg.catalog import load_catalog
from pyiceberg.table import CommitTableRequest, TableIdentifier
from pyiceberg.table.update import AssertRefSnapshotId, AssertTableUUID, SetSnapshotRefUpdate

from undo.graph import Snapshot, Table

URI = os.environ.get("CATALOG_URI", "http://localhost:8181/catalog")
WAREHOUSE = os.environ.get("CATALOG_WAREHOUSE", "demo")


def _namespaces(catalog, parent=()):
    for namespace in catalog.list_namespaces(parent):
        yield namespace
        yield from _namespaces(catalog, namespace)


def _open():
    """The catalog, and {dotted name: name in parts} for every table in it."""
    catalog = load_catalog("lake", type="rest", uri=URI, warehouse=WAREHOUSE)
    names = {name for namespace in _namespaces(catalog) for name in catalog.list_tables(namespace)}
    return catalog, {".".join(name): name for name in sorted(names)}


def read_tables():
    """Every table in the catalog with its history. Reads metadata only."""
    catalog, names = _open()
    return {dotted: _table(dotted, catalog.load_table(name).metadata) for dotted, name in names.items()}


def _change(name, move, main):
    """Move `main` back, only if the table is still the same one and still at the expected snapshot."""
    return CommitTableRequest(
        identifier=TableIdentifier(namespace=name[:-1], name=name[-1]),
        requirements=(AssertTableUUID(uuid=move["uuid"]),
                      AssertRefSnapshotId(ref="main", **{"snapshot-id": int(move["expected_snapshot"])})),
        # this replaces the whole ref, so its retention settings must be sent along or they are lost
        updates=(SetSnapshotRefUpdate(**{
            "ref-name": "main", "type": "branch", "snapshot-id": int(move["restore_snapshot"]),
            "max-ref-age-ms": main.max_ref_age_ms, "max-snapshot-age-ms": main.max_snapshot_age_ms,
            "min-snapshots-to-keep": main.min_snapshots_to_keep}),))


def commit(moves):
    """Send every move in one request, once. Returns "done", "rejected" or "unknown", and the server's words."""
    catalog, names = _open()
    changes = [_change(names[m["table"]], m, catalog.load_table(names[m["table"]]).metadata.refs["main"]) for m in moves]
    body = '{"table-changes": [' + ", ".join(c.model_dump_json(by_alias=True, exclude_none=True) for c in changes) + "]}"
    try:
        # no redirects: a redirected POST can turn into a GET that looks like success
        reply = catalog._session.post(catalog.url("transactions/commit"), data=body.encode(), timeout=60, allow_redirects=False,
                                      headers={"Content-Type": "application/json"})
    except (Exception, KeyboardInterrupt) as problem:  # it may have arrived all the same
        return "unknown", type(problem).__name__
    if reply.status_code in (200, 204):
        return "done", ""
    sure = 400 <= reply.status_code < 500 and reply.status_code != 408
    return "rejected" if sure else "unknown", f"HTTP {reply.status_code}: {reply.text[:300]}"


def _table(name, meta):
    snapshots = {}
    for s in meta.snapshots:
        # No summary means an unknown operation: "overwrite" is the one that is never trusted.
        op = s.summary.operation.value if s.summary else "overwrite"
        summary = s.summary.additional_properties if s.summary else {}
        snapshots[s.snapshot_id] = Snapshot(s.snapshot_id, s.parent_snapshot_id, s.timestamp_ms, op, s.sequence_number, s.schema_id, summary)
    return Table(name, str(meta.table_uuid), meta.current_snapshot_id, snapshots,
                 [(e.timestamp_ms, e.snapshot_id) for e in meta.snapshot_log],
                 {ref: r.snapshot_id for ref, r in meta.refs.items()}, meta.current_schema_id)
