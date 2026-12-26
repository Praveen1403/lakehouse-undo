"""undo plan <table> <snapshot>: what a bad load reached, and how to go back.
undo apply <plan.json>: go back, all tables in one commit or none.
undo replay <applied plan>: run the undone jobs again, in their old order.

A plan that is safe to apply goes to plan.json. A refused plan writes no file and
removes an older plan.json, so it cannot be applied by mistake. `apply` keeps its own
copy, plan-<hash>.applied.json, for `replay`. Format 1:

  format, catalog {uri, warehouse}, bad {table, snapshot, time}
  tables: every table to roll back, in the order the bad data reached them
    table, uuid         the table's name, and the identity it must still have
    expected_snapshot   must still be current when the plan is applied
    restore_snapshot    where to go back to
    path                [{table, snapshot}] from the bad load to this table
    undone              snapshots that stop being current, oldest first:
                        snapshot, time, at_ms, operation, added_records, reason, read_bad,
                        jobs (Spark app names), runs (IDs of those app runs)
  clean_now, warnings, not_covered: as printed

Snapshot IDs are strings: many JSON readers turn a 64-bit number into a float.
"""

import argparse
import hashlib
import json
import shlex
import subprocess
import sys
from itertools import groupby
from pathlib import Path

import strictyaml

from undo import catalog, graph

PLAN = Path("plan.json")
KEYS = ("table", "uuid", "expected_snapshot", "restore_snapshot")


def render(plan):
    bad, tables = plan["bad"], plan["tables"]
    out = [f"BAD LOAD  {bad['table']}  snapshot {bad['snapshot']}  {bad['time']}"]
    if plan["refusals"]:
        out.append("REFUSED   not safe to apply: see the end")
    out += ["", f"AFFECTED: {len(tables)} table(s), counting the bad table itself if it still holds the bad rows"]
    for number, t in enumerate(tables, 1):
        restore = f"{t['restore_snapshot']}  ({t['restore_time']})" if t["restore_snapshot"] else "NONE"
        out += ["", f"{number}. {t['table']}", f"   now      {t['expected_snapshot']}", f"   back to  {restore}"]
        if len(t["path"]) > 1:
            out.append("   why      " + " -> ".join(name for name, _ in groupby(p["table"] for p in t["path"])))
        else:
            out.append("   why      this is the bad load")
        out.append("   undone")
        for s in t["undone"]:
            rows = "" if s["added_records"] is None else f"  +{s['added_records']} rows"
            source = f" ({', '.join(s['read_bad'])})" if s["read_bad"] else ""
            out.append(f"     {s['snapshot']}  {s['time']}  {s['operation']}{rows}  {s['reason']}{source}")
    good = [(t["table"], s) for t in tables for s in t["undone"] if "on top of bad data" in s["reason"]]
    out += ["", "GOOD LOADS LOST: load these again afterwards" if good else "GOOD LOADS LOST: none"]
    out += [f"  {name}  {s['snapshot']}  {s['time']}  {s['reason']}  job: {', '.join(s['jobs']) or 'unknown'}" for name, s in good]
    if plan["clean_now"]:
        out += ["", "HELD BAD DATA BEFORE, CLEAN NOW (left alone)"] + [f"  {name}" for name in plan["clean_now"]]
    for title, key in (("WARNINGS", "warnings"), ("NOT COVERED", "not_covered")):
        if plan[key]:
            out += ["", title] + [f"  - {line}" for line in plan[key]]
    if plan["refusals"]:
        out += ["", "REFUSED: this plan is not safe to apply"] + [f"  - {line}" for line in plan["refusals"]]
    return "\n".join(out)


def plan(args):
    PLAN.unlink(missing_ok=True)
    # Events first: a load that lands in between then shows up as a snapshot without lineage, not as nothing.
    with open(args.events, encoding="utf-8", errors="replace") as file:
        runs, broken = graph.read_events(file)
    result = graph.make_plan(catalog.read_tables(), runs, args.table, args.snapshot, broken)
    print(render(result))
    if result["refusals"]:
        print("\nNo plan.json written. Nothing was changed.")
        return 1
    if not result["tables"]:
        print("\nNothing to undo. No plan.json written.")
        return 0
    PLAN.write_text(json.dumps({"format": 1, "catalog": {"uri": catalog.URI, "warehouse": catalog.WAREHOUSE}, **result}, indent=2) + "\n")
    print(f"\nWrote {PLAN}. Nothing was changed.")
    return 0


def load_plan(path):
    """A plan this version wrote, for this catalog, that is safe to apply. Anything else is refused."""
    try:
        saved = json.loads(Path(path).read_text())
        moves = saved["tables"]
        names = [m["table"] for m in moves]
        whole = all(isinstance(m[key], str) for m in moves for key in KEYS)
        whole = whole and all(int(m[key]) >= 0 for m in moves for key in KEYS[2:])
        same = saved["catalog"] == {"uri": catalog.URI, "warehouse": catalog.WAREHOUSE}
        ok = saved["format"] == 1 and whole and moves and len(set(names)) == len(names) and not saved["refusals"]
        str(saved["bad"]["table"]), int(saved["bad"]["snapshot"])
    except FileNotFoundError:
        raise graph.Refused(f"there is no {path}. Run `undo plan` first") from None
    except (ValueError, KeyError, TypeError) as problem:
        raise graph.Refused(f"{path} is not a plan I can read: {type(problem).__name__}") from None
    if not ok:
        raise graph.Refused(f"{path} is not a plan that is safe to apply. Run `undo plan` again")
    if not same:
        raise graph.Refused(f"{path} was made for another catalog: {saved['catalog']}")
    return saved


def current(tables, name):
    return str(tables[name].current) if name in tables else "no table"


def landed(tables, move):
    """Was this table taken back, even if something wrote to it since? After the last time it was at the
    plan's snapshot, the catalog's log then shows the restore point."""
    table = tables.get(move["table"])
    if not table or table.uuid != move["uuid"] or current(tables, move["table"]) == move["expected_snapshot"]:
        return False
    heads = [str(sid) for _, sid in table.log]
    since = heads[::-1].index(move["expected_snapshot"]) if move["expected_snapshot"] in heads else 0
    return str(table.current) == move["restore_snapshot"] or move["restore_snapshot"] in heads[len(heads) - since:]


def bad_plan(args, bad):
    """Look again from scratch -> (tables, the plan as it would be now). Events first, as in plan()."""
    with open(args.events, encoding="utf-8", errors="replace") as file:
        runs, broken = graph.read_events(file)
    tables = catalog.read_tables()
    return tables, graph.make_plan(tables, runs, bad["table"], int(bad["snapshot"]), broken)


def keep(path):
    """A copy that a later `undo plan` does not remove: replay still needs it."""
    text = Path(path).read_bytes()
    copy = Path(f"plan-{hashlib.sha256(text).hexdigest()[:12]}.applied.json")
    copy.write_bytes(text)
    return copy


def report_leftover(plan):
    """A job outside the plan can read bad data between the check and the commit. 1 if one may have."""
    if not plan["tables"] and not plan["refusals"]:
        return 0
    print("\nBUT bad data is still in, or may be in: " + ", ".join([t["table"] for t in plan["tables"]] + plan["refusals"])
          + "\nA job may have copied it just before the commit. Run `undo plan` again.")
    return 1


def apply(args):
    saved = load_plan(args.plan)
    moves = saved["tables"]
    tables, fresh = bad_plan(args, saved["bad"])
    if all(landed(tables, m) for m in moves):
        since = [m["table"] for m in moves if current(tables, m["table"]) != m["restore_snapshot"]]
        print("Already applied: every table was taken back. Nothing was changed now."
              + (f"\nThese have changed again since: {', '.join(since)}" if since else "")
              + f"\nTo run the jobs again: uv run undo replay {keep(args.plan)}")
        return report_leftover(fresh)
    moved = [m["table"] for m in moves if current(tables, m["table"]) != m["expected_snapshot"]]
    if moved:
        raise graph.Refused(f"changed since the plan was made: {', '.join(moved)}. Nothing was changed. Run `undo plan` again")
    if fresh["refusals"]:
        raise graph.Refused("this is no longer safe. Nothing was changed. Run `undo plan` again\n  " + "\n  ".join(fresh["refusals"]))

    def wanted(plan):  # not `path`: it may differ between two equally good runs
        return {tuple(t[key] for key in KEYS) for t in plan["tables"]}

    if wanted(fresh) != wanted(saved):
        other = sorted({t[0] for t in wanted(fresh) ^ wanted(saved)})
        raise graph.Refused(f"a new plan would differ for: {', '.join(other)}. Nothing was changed. Run `undo plan` again")

    news = [w for w in fresh["warnings"] if w not in saved.get("warnings", [])]
    if news:  # for example a job that reads the bad data right now, and would write it after the commit
        raise graph.Refused("there is something new since the plan was made. Nothing was changed. Run `undo plan` again\n  " + "\n  ".join(news))

    kept = keep(args.plan)  # before the commit: replay needs it, however this ends
    state, words = catalog.commit(moves)
    if state != "done":
        # ask the catalog what is true, also after a rejection: something in between may have sent it twice
        try:
            tables = catalog.read_tables()
        except Exception:
            state, tables = "unknown", {}
        if tables and all(landed(tables, m) for m in moves):
            state = "done"
        elif state == "rejected":
            raise graph.Refused(f"the catalog refused the commit, so nothing was changed. Run `undo plan` again. It said: {words}")
        else:
            print(f"UNKNOWN: no clear answer from the catalog ({words}). {'The tables have not been taken back so far, but the' if tables else 'The'} "
                  "request may still arrive. Wait a minute and run the same command again.")
            return 2
    for m in moves:
        print(f"  {m['table']}  back to {m['restore_snapshot']}")
    print(f"Rolled back {len(moves)} table(s) in one commit. Not covered, as listed in the plan: anything outside these tables.")
    print(f"To run the jobs again: uv run undo replay {kept}")
    try:
        _, after = bad_plan(args, saved["bad"])
    except Exception as problem:
        print(f"\nThe tables are rolled back, but the last check failed ({type(problem).__name__}). Run `undo plan` again to see if bad data is left.")
        return 1
    return report_leftover(after)


def replay_steps(saved, commands):
    """One step per old app run, even if it wrote several tables: [{key, name, tables, command}], oldest first."""
    steps = {}
    for t in saved["tables"]:
        for s in t["undone"]:
            if s["reason"] == "maintenance":
                continue
            key = s["runs"][0] if len(s["runs"]) == 1 else s["snapshot"]
            step = steps.setdefault(key, {"key": key, "jobs": s["jobs"], "snapshots": [], "tables": [], "reads": [], "at": s["at_ms"]})
            step["snapshots"].append(s["snapshot"])
            step["tables"].append(t["table"])
            step["at"] = min(step["at"], s["at_ms"])
            step["reads"].append((s["at_ms"], s["read_bad"]))
    missing = []
    for step in steps.values():
        job = commands.get(step["jobs"][0]) if len(step["jobs"]) == 1 else None
        found = [c for c in (commands.get(snapshot, job) for snapshot in step["snapshots"]) if c is not None]
        step["name"] = f"{', '.join(step['jobs']) or 'unknown job'} -> {', '.join(step['tables'])}"
        step["command"] = found[0] if found else None
        if len(set(found)) > 1:
            raise graph.Refused(f"one app run made snapshots {', '.join(step['snapshots'])} ({step['name']}), so it runs again as a whole, but "
                                "the jobs file has different commands for them. Nothing was run. Give them all the same command")
        if not found:
            missing.append(f"{step['name']}, snapshot {step['snapshots'][0]}")
    if missing:
        raise graph.Refused("no command for these. Nothing was run. Add the job name or the snapshot ID to the jobs file, "
                            "with an empty command to skip it:\n  " + "\n  ".join(missing))
    # A step runs where its first write was. It must not need what a later step builds.
    made = [(s["at_ms"], t["table"], steps[s["runs"][0] if len(s["runs"]) == 1 else s["snapshot"]])
            for t in saved["tables"] for s in t["undone"] if s["reason"] != "maintenance"]
    for step in steps.values():
        for at, tables in step["reads"]:
            for when, table, source in made:
                if table in tables and when < at and source["at"] > step["at"]:
                    raise graph.Refused(f"no single order is right: {step['name']} read {table}, which {source['name']} had built in between. "
                                        "Nothing was run. Run these jobs by hand")
    return sorted(steps.values(), key=lambda s: s["at"])


def read_jobs(path):
    """{job name or snapshot ID: command}. Everything stays text, so a long ID stays exact."""
    try:
        return dict(strictyaml.load(Path(path).read_text(), strictyaml.MapPattern(strictyaml.Str(), strictyaml.Str())).data)
    except FileNotFoundError:
        raise graph.Refused(f"there is no {path}. It lists the command for each job") from None
    except strictyaml.YAMLError as problem:
        raise graph.Refused(f"cannot read {path}: {problem}") from None


def run_job(command):
    """Run it to its end -> what went wrong, or "". Ctrl-C does not reach the job: `docker compose run`
    would exit at once, while its container goes on and still writes."""
    job = subprocess.Popen(command, start_new_session=True)
    try:
        code = job.wait()
    except KeyboardInterrupt:
        print("\nCtrl-C: stopping after this job. Press it again to leave now, with the job still running.", flush=True)
        return f"interrupted, and the job ended with exit code {job.wait()}"
    return f"exit code {code}" if code else ""


def replay(args):
    saved = load_plan(args.plan)
    steps = replay_steps(saved, read_jobs(args.jobs))
    mark = hashlib.sha256(Path(args.plan).read_bytes()).hexdigest()
    progress = Path(args.plan).with_name(f"plan-{mark[:12]}.progress.json")  # the same for every copy of this plan
    state = json.loads(progress.read_text()) if progress.exists() else {}

    def save():
        part = progress.with_suffix(".part")
        part.write_text(json.dumps(state, indent=2) + "\n")
        part.replace(progress)

    def heads():
        tables.update(catalog.read_tables())
        return {m["table"]: current(tables, m["table"]) for m in saved["tables"]}

    def written(step, now):
        return [t for t in dict.fromkeys(step["tables"]) if now[t] != state["heads"][t]]

    def writes(table):
        """How often the table's head moved since the last step."""
        log = [str(sid) for _, sid in tables[table].log] if table in tables else []
        return log[::-1].index(state["heads"][table]) if state["heads"][table] in log else 0

    tables = {}
    now = heads()
    if state.get("plan") != mark:
        away = [m["table"] for m in saved["tables"] if now[m["table"]] != m["restore_snapshot"]]
        if away:
            raise graph.Refused(f"not at the restore point: {', '.join(away)}. Run `undo apply` first. If you did, something has written to them since. Nothing was run")
        state = {"plan": mark, "heads": now, "done": [], "running": None, "ended": True}
    if not state["ended"]:
        if not args.job_ended:
            name = next(s["name"] for s in steps if s["key"] == state["running"])
            raise graph.Refused(f"I did not see this job end last time: {name}. If it still runs, a second run could write the "
                                "same data twice. Nothing was run. Make sure that it has ended, then add --job-ended")
        state["ended"] = True

    for number, step in enumerate(steps, 1):
        if step["key"] in state["done"]:
            continue
        title = f"{number}/{len(steps)}  {step['name']}"
        others = [t for t in now if now[t] != state["heads"][t] and not (state["running"] == step["key"] and t in step["tables"])]
        if others:
            raise graph.Refused(f"something else changed {', '.join(others)} since the last step. Stopped before {title}")
        did = written(step, now)
        short = [t for t in dict.fromkeys(step["tables"]) if writes(t) < step["tables"].count(t)]
        if did and short:
            raise graph.Refused(f"{title}: it stopped halfway last time. It wrote less than before to {', '.join(short)}. Finish or undo that by hand")
        if did:
            print(f"{title}: stopped last time, but only after it wrote its data. Not run again")
        elif not step["command"]:
            print(f"{title}: skipped, as the jobs file says")
        else:
            print(f"{title}: {step['command']}", flush=True)
            state |= {"running": step["key"], "ended": False}
            save()
            try:
                problem = run_job(shlex.split(step["command"]))
            except (OSError, ValueError) as error:  # it never started
                problem = f"{type(error).__name__}: {error}"
            except KeyboardInterrupt:
                print(f"\nLEFT {title}: it may still be running. Make sure that it has ended before you replay again.")
                return 1
            state["ended"] = True
            save()
            if not problem:
                now = heads()
                left = set(step["tables"]) - set(written(step, now))
                problem = left and f"it ended without an error, but wrote nothing to {', '.join(sorted(left))}"
            if problem:
                print(f"\nSTOPPED at {title}: {problem}.\nThe {number - 1} step(s) before it are done. Fix the job, then run the same command to continue.")
                return 1
        state["heads"] |= {t: now[t] for t in step["tables"]}
        state["done"].append(step["key"])
        state["running"] = None
        save()
    print(f"All {len(steps)} job run(s) are done.")
    return 0


def main():
    parser = argparse.ArgumentParser(prog="undo")
    commands = parser.add_subparsers(required=True)
    p = commands.add_parser("plan", help="show what a bad load reached; changes no table")
    p.add_argument("table", help="as in the catalog, for example demo.raw_orders")
    p.add_argument("snapshot", type=int)
    p.add_argument("--events", default="events/events.jsonl")
    p.set_defaults(run=plan)
    a = commands.add_parser("apply", help="roll back every table in the plan, in one commit")
    a.add_argument("plan", help="the file that `undo plan` wrote")
    a.add_argument("--events", default="events/events.jsonl")
    a.set_defaults(run=apply)
    r = commands.add_parser("replay", help="run the undone jobs again; run it again to continue after a failure")
    r.add_argument("plan", help="the plan that was applied")
    r.add_argument("--jobs", default="jobs.yaml", help="the command for each job")
    r.add_argument("--job-ended", action="store_true", help="you checked that the job replay lost sight of has ended")
    r.set_defaults(run=replay)
    args = parser.parse_args()
    try:
        sys.exit(args.run(args))
    except graph.Refused as problem:
        sys.exit(f"REFUSED: {problem}")
    except Exception as problem:  # catalog down, table dropped mid-read, no events file
        sys.exit(f"STOPPED: could not read everything: {type(problem).__name__}: {problem}")
