"""Finds what a bad load reached. Pure: events and table histories in, plan out, no network.

It follows snapshots, not table names. Two things carry bad data forward:
  read  a job read a bad snapshot and wrote a new one, in any table;
  kept  a snapshot sits on a bad one in the same table and still holds its rows.
A table is affected when its *current* snapshot holds bad data. Going back means
its nearest older snapshot that does not.

A read that is possible but not proven never adds a table and never drops one:
it makes the plan refuse and name the table. A snapshot that replaced only some
files counts as still holding the bad rows, and the plan warns about it.
"""

import json
import re
from bisect import bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime

# How far the clocks of two writers may disagree before "older" stops meaning "could not have read it".
CLOCK_SLACK_MS = 60_000
# Spark's plan node, inside the job name. The OVERWRITE facet is no proof: MERGE and UPDATE set it too.
FULL_OVERWRITE = re.compile(r"\.(overwrite_by_expression|overwrite_partitions_dynamic)\.")
NO_EVENT = "has no complete lineage event, so what it was built from is unknown"


class Refused(Exception):
    """The question itself cannot be answered."""


@dataclass
class Snapshot:
    id: int
    parent: int | None
    ts: int
    op: str = "append"
    seq: int | None = None
    schema: int | None = None
    summary: dict = field(default_factory=dict)

    def count(self, key):
        value = str(self.summary.get(key, ""))
        return int(value) if value.isdigit() else None


@dataclass
class Table:
    name: str
    uuid: str
    current: int | None
    snapshots: dict[int, Snapshot]
    log: list[tuple[int, int]]  # (time, snapshot) each time the table's head moved
    refs: dict[str, int] = field(default_factory=dict)
    schema: int | None = None


@dataclass
class Run:
    id: str
    job: str = ""
    app: str = ""
    parent: str | None = None
    start: int | None = None
    types: set = field(default_factory=set)
    inputs: set = field(default_factory=set)  # (table name, snapshot or None, is Iceberg)
    outputs: set = field(default_factory=set)  # same, from COMPLETE events only
    end: int = 0


@dataclass
class Node:
    """A snapshot, or a write to something that is not an Iceberg table."""

    table: str
    ts: int
    snap: Snapshot | None = None  # None: not in the catalog, known only from events
    unknown: str | None = NO_EVENT
    runs: list = field(default_factory=list)


@dataclass
class Edge:
    src: object
    dst: object
    kind: str  # read or kept
    sure: bool = True
    why: str = ""


# ---- events


def _millis(text):
    when = datetime.fromisoformat(text)
    return round((when if when.tzinfo else when.replace(tzinfo=UTC)).timestamp() * 1000)


def _dataset(d):
    facets = d.get("facets") or {}
    links = (facets.get("symlinks") or {}).get("identifiers") or []
    storage = (facets.get("storage") or {}).get("storageLayer")
    iceberg = storage == "iceberg" or (facets.get("catalog") or {}).get("framework") == "iceberg"
    version = (facets.get("version") or {}).get("datasetVersion")
    # Only exact integers: a float has already lost digits of a 64-bit ID.
    exact = type(version) is int or isinstance(version, str) and re.fullmatch(r"-?\d+", version)
    if exact and storage is None:
        iceberg = True
    name = next((i["name"] for i in links if i.get("type") == "TABLE"), None)
    if not iceberg:
        name = f"{d['namespace']}/{d['name']}"
    return name or d["name"], int(version) if exact and iceberg else None, iceberg


def read_events(lines):
    """Event lines, in any order and with repeats -> (runs by ID, numbers of the unreadable lines)."""
    runs, broken = {}, []
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
            if "run" not in event and "schemaURL" in event:
                continue  # a dataset or job event: says nothing about a run
            when, kind = _millis(event["eventTime"]), event.get("eventType")
            facet = (event["run"].get("facets") or {}).get("parent") or {}
            parent = facet["run"]["runId"] if facet else None
            app = facet["job"]["name"] if facet else event["job"]["name"]
            inputs = {_dataset(d) for d in event.get("inputs") or []}
            outputs = {_dataset(d) for d in event.get("outputs") or []}
            run_id, job = event["run"]["runId"], event["job"]["name"]
        except (ValueError, KeyError, TypeError, AttributeError):
            broken.append(number)
            continue
        run = runs.setdefault(run_id, Run(run_id))
        run.job, run.app, run.parent = job, app, parent or run.parent
        run.types.add(kind)
        run.end = max(run.end, when)
        run.inputs |= inputs
        if kind == "START":
            run.start = min(when, run.start or when)
        if kind == "COMPLETE":
            run.outputs |= outputs
    return runs, broken


# ---- graph


class Graph:
    def __init__(self, tables, runs):
        self.tables, self.runs = tables, runs
        self.nodes, self.into, self.out = {}, defaultdict(list), defaultdict(list)
        self.aliases = defaultdict(set)  # a name used in events -> the tables' names today
        self._add_nodes()
        self._history()
        for run in runs.values():
            self._link_run(run)
        self._link_memory()
        self._link_parents()

    def _edge(self, *args, **kw):
        edge = Edge(*args, **kw)
        self.into[edge.dst].append(edge)
        self.out[edge.src].append(edge)

    def _add_nodes(self):
        for table in self.tables.values():
            for s in table.snapshots.values():
                if s.id in self.nodes:
                    raise Refused(f"snapshot {s.id} is in both {self.nodes[s.id].table} and {table.name}: cannot tell them apart")
                # Compaction only moves rows, so it needs no lineage of its own.
                self.nodes[s.id] = Node(table.name, s.ts, s, None if s.op == "replace" else NO_EVENT)
        gone, self.lost_parents = {}, set()
        for run in self.runs.values():
            for name, sid, iceberg in run.inputs | run.outputs:
                if sid in self.nodes:
                    self.aliases[name].add(self.nodes[sid].table)
                elif sid is not None:
                    old = gone.get(sid)
                    gone[sid] = (name, min(run.end, old[1]) if old else run.end)
        for sid, (name, ts) in gone.items():
            self.nodes[sid] = Node(self._today(name), ts)
        for table in self.tables.values():
            for s in table.snapshots.values():
                if s.parent is not None and s.parent not in self.nodes:
                    self.nodes[s.parent] = Node(table.name, s.ts)
                    self.lost_parents.add(s.parent)
        for run in self.runs.values():
            for name, sid, iceberg in run.outputs:
                if not iceberg:
                    self.nodes[name, run.id] = Node(name, run.end, unknown=None, runs=[run])

    def _today(self, name):
        now = self.aliases[name]
        return next(iter(now)) if name not in self.tables and len(now) == 1 else name

    def _history(self):
        """table -> [(time, node)]: heads the catalog logged, and apart from them everything else."""
        self.heads, self.others = defaultdict(list), defaultdict(list)
        logged = set()
        for table in self.tables.values():
            self.heads[table.name] = sorted((ts, sid) for ts, sid in table.log if sid in table.snapshots)
            logged |= {sid for _, sid in self.heads[table.name]}
        for key, node in self.nodes.items():
            if key not in logged and key not in self.lost_parents:
                self.others[node.table].append((node.ts, key))
        for entries in self.others.values():
            entries.sort(key=lambda e: e[0])

    def _could_read(self, name, start, end):
        """What a job running from start to end may have found in the table."""
        found, head_ts = set(), 0
        for entries in (self.heads[name], self.others[name]):
            cut = 0 if start is None else bisect_right(entries, start, key=lambda e: e[0])
            found |= {key for _, key in entries[cut:bisect_right(entries, end, key=lambda e: e[0])]}
            # At the start it saw the latest head, or something newer that the log no longer shows.
            if cut and entries[cut - 1][0] >= head_ts:
                head_ts = entries[cut - 1][0]
                found.add(entries[cut - 1][1])
        return found

    def _link_run(self, run):
        targets = {sid for _, sid, _ in run.outputs if sid is not None}
        targets |= {(name, run.id) for name, _, iceberg in run.outputs if not iceberg}
        parent = self.runs.get(run.parent)
        starts = [r.start for r in (run, parent) if r and r.start is not None]
        # The job may have opened its inputs any time after its Spark app started.
        start = min(starts, default=None)
        for target in targets:
            node = self.nodes[target]
            if node.snap and run.start is not None and node.ts < run.start:
                continue  # the job wrote nothing: this was already the latest version
            if run not in node.runs:
                node.runs.append(run)
            if node.unknown == NO_EVENT and run.start is not None:  # only START may have named the inputs
                node.unknown = None
            recorded = defaultdict(set)
            for name, sid, iceberg in run.inputs:
                recorded[self.nodes[sid].table if sid is not None else self._today(name)] |= {sid} - {None}
                if sid is None and iceberg and self._today(name) not in self.tables and not self.others[self._today(name)]:
                    node.unknown = f"was built from {name}, but the event has no snapshot and the table is not in the catalog"
            for table, seen in recorded.items():
                if table == node.table and node.snap:
                    # Its own old rows, even if it then replaced every file.
                    for sid in (seen | {node.snap.parent}) - {None, target}:
                        if self.nodes[sid].ts <= node.ts:
                            self._edge(sid, target, "kept")
                    # It may also have read an older version that another job replaced while it ran.
                    for sid in self._could_read(table, start, node.ts) - seen - {node.snap.parent, target}:
                        self._edge(sid, target, "read", False, f"job {run.app} may have read it: its own table changed while the job ran")
                    continue
                for sid in (seen | self._could_read(table, start, node.ts)) - {target}:
                    late = self.nodes[sid].ts > node.ts
                    if self.nodes[sid].ts > node.ts + CLOCK_SLACK_MS:
                        continue
                    sure = sid in seen and not late
                    why = "" if sure else f"job {run.app} may have read it: " + (
                        "the event does not say which snapshot was read" if not seen
                        else "the table changed while the job ran, and the event may name the wrong snapshot")
                    self._edge(sid, target, "read", sure, why)

    def _link_memory(self):
        """A write that names no input may hold what its app read before, for example with collect()."""
        apps = defaultdict(list)
        for run in self.runs.values():
            if run.parent and run.inputs:
                apps[run.parent].append(run)
        for key, node in list(self.nodes.items()):
            if any(run.inputs for run in node.runs):
                continue
            for run in node.runs:
                for other in apps[run.parent]:
                    if (other.start or other.end) > node.ts:
                        continue
                    for name, sid, _ in other.inputs:
                        for src in {sid} if sid is not None else self._could_read(self._today(name), other.start, other.end):
                            if src != key:
                                self._edge(src, key, "read", False, f"job {run.app} names no input for it, but the same app read this before")

    def _link_parents(self):
        for key, node in self.nodes.items():
            s = node.snap
            if s and s.parent is not None and self.keeps(key) != "no":
                self._edge(s.parent, key, "kept")
        # Without a catalog entry the parent is unknown, so the one before it may live on in it.
        for name, entries in self.others.items():
            line = sorted(entries + self.heads.get(name, []), key=lambda e: e[0])
            for (_, before), (_, key) in zip(line, line[1:]):
                if self.nodes[key].snap is None:
                    self._edge(before, key, "kept", False, f"{name} may have kept older rows: that version is not in the catalog to check")

    def keeps(self, key):
        """Does the snapshot still hold its parent's rows? yes, no, or maybe (some files were replaced)."""
        node, s = self.nodes[key], self.nodes[key].snap
        if s.op in ("append", "replace"):
            return "yes"
        if s.count("total-records") == 0 or s.count("total-data-files") == 0:
            return "no"
        if s.op == "delete":
            return "maybe"
        all_new = s.count("total-data-files") is not None and s.count("added-data-files") == s.count("total-data-files")
        # MERGE and UPDATE can rewrite every file and still copy old rows, so new files alone prove nothing.
        replaced = bool(node.runs) and all(FULL_OVERWRITE.search(r.job) for r in node.runs)
        return "no" if all_new and replaced and s.count("total-delete-files") == 0 else "maybe"

    def spread(self, roots, sure_only):
        """Everything reachable from the roots -> the edge it was first reached by (None for a root)."""
        reached, queue = dict.fromkeys(roots), deque(roots)
        while queue:
            for edge in self.out[queue.popleft()]:
                if edge.dst not in reached and (edge.sure or not sure_only):
                    reached[edge.dst] = edge
                    queue.append(edge.dst)
        return reached

    def path(self, reached, key):
        steps = [key]
        while reached[steps[-1]]:
            steps.append(reached[steps[-1]].src)
        return steps[::-1]


# ---- plan


def _time(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _before(table, s):
    """The table's previous state. A replaced table has no parent, so ask the log."""
    if s.parent is not None:
        return s.parent
    log = [sid for _, sid in table.log]
    earlier = log[: log.index(s.id)] if s.id in log else []
    return earlier[-1] if earlier else None


def make_plan(tables, runs, bad_table, bad_id, broken=()):
    if bad_table not in tables:
        raise Refused(f"no table {bad_table} in the catalog. Tables: {', '.join(sorted(tables)) or 'none'}")
    if bad_id not in tables[bad_table].snapshots:
        have = "\n".join(f"  {s.id}  {_time(s.ts)}  {s.op}" for s in sorted(tables[bad_table].snapshots.values(), key=lambda s: s.ts))
        raise Refused(f"{bad_id} is not a snapshot of {bad_table}: wrong ID, or it has expired. It has:\n{have}")

    g = Graph(tables, runs)
    bad_ts = g.nodes[bad_id].ts
    tainted = g.spread([bad_id], sure_only=True)
    since = bad_ts - CLOCK_SLACK_MS
    unknown = [k for k, n in g.nodes.items() if n.unknown and n.ts >= since and k != bad_id]
    # Bad data first, so a doubt is explained from the bad load where it can be.
    reached = g.spread([bad_id, *unknown], sure_only=False)
    doubtful = reached.keys() - tainted.keys()

    def label(key):
        node = g.nodes[key]
        return {"table": node.table, "snapshot": str(key) if isinstance(key, int) else None}

    def explain(key):
        steps = g.path(reached, key)
        text = " -> ".join(f"{g.nodes[k].table}@{k}" if isinstance(k, int) else g.nodes[k].table for k in steps)
        reasons = [f"{steps[0]} {g.nodes[steps[0]].unknown}"] if steps[0] != bad_id else []
        reasons += [reached[k].why for k in steps[1:] if reached[k].why]
        return f"{text}: {'; '.join(dict.fromkeys(reasons))}"

    affected, clean_now, warnings, refusals, not_covered = [], [], [], [], []

    for table in tables.values():
        for ref, sid in sorted(table.refs.items()):
            if ref != "main" and (sid in tainted or sid in doubtful):
                not_covered.append(f"{table.name}: branch or tag '{ref}' {'holds' if sid in tainted else 'may hold'} bad data and is not rolled back")
        if table.current is None:
            continue
        if table.current in doubtful:
            refusals.append(f"{table.name} may hold bad data. {explain(table.current)}")
        if table.current not in tainted:
            if table.current not in doubtful and any(sid in tainted for sid in table.snapshots):
                clean_now.append(table.name)
            continue

        undone, at = [], table.current
        while at in tainted and at in table.snapshots:
            undone.append(at)
            at = _before(table, table.snapshots[at])
        undone.reverse()
        first = table.snapshots[undone[0]]
        restore = table.snapshots.get(at)
        if at is None and first.seq == 1:
            refusals.append(f"{table.name} has no restore point: it was created from bad data. Drop it or rebuild it yourself, then plan again")
        elif restore is None:
            refusals.append(f"{table.name}: the snapshot before {first.id}{f' ({at})' if at is not None else ''} has expired, so there is no safe way back")
        elif at in doubtful:
            refusals.append(f"{table.name}: the restore point {at} may hold bad data too. {explain(at)}")
        elif restore.schema != table.schema:
            warnings.append(f"{table.name}: its columns changed after the restore point. Going back restores rows, not columns")

        steps = []
        for sid in undone:
            s, node = table.snapshots[sid], g.nodes[sid]
            reads = sorted({g.nodes[e.src].table for e in g.into[sid] if e.kind == "read" and e.src in tainted and e.sure})
            if sid == bad_id:
                reason = "bad load"
            elif reads:
                reason = "built from bad data"
            elif s.op == "replace":
                reason = "maintenance"
            else:
                reason = "unknown source, on top of bad data" if node.unknown else "good load, on top of bad data"
            steps.append({"snapshot": str(sid), "time": _time(s.ts), "at_ms": s.ts, "operation": s.op, "added_records": s.count("added-records"),
                          "jobs": sorted({r.app for r in node.runs}),
                          "runs": sorted({r.parent or r.id for r in node.runs}), "reason": reason, "read_bad": reads})
            if sid != bad_id and not reads and g.keeps(sid) == "maybe":
                later = sorted({g.nodes[k].table for k in g.spread([sid], sure_only=True)} & tables.keys() - {table.name})
                warnings.append(f"{table.name}: {sid} ({s.op}) replaced or deleted only some rows. The bad ones may be gone already; it is undone to be safe"
                                + (f". So is everything built from it: {', '.join(later)}" if later else ""))
            mixed = {e.src for e in g.into[sid] if not e.sure and e.src not in tainted}
            if reads and mixed:
                warnings.append(f"{table.name}: {', '.join(reads)} changed while the job for {sid} ran, so it may have read good data. It is undone to be safe")
        affected.append({
            "table": table.name, "uuid": table.uuid, "expected_snapshot": str(table.current),
            "restore_snapshot": str(at) if restore else None, "restore_time": _time(restore.ts) if restore else None,
            "path": [label(k) for k in g.path(tainted, undone[0])], "undone": steps, "_order": first.ts})

    affected.sort(key=lambda t: (t.pop("_order"), t["table"]))

    again = {run for t in affected for s in t["undone"] for run in s["runs"]}
    undone = {int(s["snapshot"]) for t in affected for s in t["undone"]}
    extra = defaultdict(set)
    for run in runs.values():
        if (run.parent or run.id) in again:
            extra[run.app] |= {g.nodes[sid].table for _, sid, _ in run.outputs
                               if sid is not None and sid not in undone and run in g.nodes[sid].runs}
    warnings += [f"job {app} also wrote {', '.join(sorted(others))}, not rolled back. Running the job again writes there again"
                 for app, others in sorted(extra.items()) if others]

    missing = defaultdict(lambda: ([], []))
    for key, node in g.nodes.items():
        if node.snap and node.unknown:
            missing[node.table][node.ts >= since].append(key)
    for name, (old, new) in sorted(missing.items()):
        for ids, when in ((new, "could have read the bad load"), (old, "older than the bad load, so not built from it")):
            if ids:
                warnings.append(f"{name}: no usable lineage for {len(ids)} snapshot(s), {when}: {', '.join(map(str, ids))}")
    if broken:
        warnings.append(f"{len(broken)} unreadable line(s) in the events file: {', '.join(map(str, broken[:20]))}")

    touched = tainted.keys() | doubtful
    gone = {g.nodes[k].table for k in touched if isinstance(k, int) and g.nodes[k].snap is None} - tables.keys()
    not_covered += [f"{name}: built from bad data or may be, but not in the catalog now (dropped or moved)" for name in sorted(gone)]
    lines = set()
    for run in runs.values():
        reads = sorted({g.nodes[sid].table for _, sid, _ in run.inputs if sid in touched})
        if not reads or run.types & {"FAIL", "ABORT"} and "COMPLETE" not in run.types:
            continue
        outside = sorted(name for name, _, iceberg in run.outputs if not iceberg)
        if "COMPLETE" not in run.types:
            warnings.append(f"job {run.app} read {', '.join(reads)} and never reported an end. If it is still running, wait and plan again")
        elif outside:
            lines.add(f"job {run.app} copied bad data from {', '.join(reads)} to {', '.join(outside)}")
        elif not run.outputs:
            lines.add(f"job {run.app} read bad data from {', '.join(reads)} and reported no output")
    not_covered += sorted(lines)
    not_covered.append("Anything outside the lakehouse: dashboards, exports, emails already sent")
    not_covered.append("Jobs that read an older snapshot by ID or time, or a branch: lineage records only the latest snapshot")

    return {"bad": {"table": bad_table, "snapshot": str(bad_id), "time": _time(bad_ts)}, "tables": affected,
            "clean_now": sorted(clean_now), "refusals": refusals, "warnings": list(dict.fromkeys(warnings)), "not_covered": not_covered}
