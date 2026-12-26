# Lakehouse Undo

[![Tests](https://github.com/Praveen1403/lakehouse-undo/actions/workflows/test.yml/badge.svg)](https://github.com/Praveen1403/lakehouse-undo/actions/workflows/test.yml)

**Undo a bad load in every Apache Iceberg table it reached, in one commit, then run the lost jobs again in the right order.**

One bad load lands in one table. An hour later, seven other tables have been built from it. This tool finds all of them and takes them back together.

It works on [Apache Iceberg](https://iceberg.apache.org) tables. Everything runs on your own machine, with made-up orders and only open-source software.

## Results

The demo has 10 tables. A bad load writes 100 orders with negative amounts into the first one, and the normal jobs then spread it. This is the last table, `kpi_report`:

| | product total | best product |
|---|---|---|
| Before | 5100 | 1100 |
| After the bad load | **-249900** | -46060 |
| After `undo apply` | 5100 | 1100 |
| After `undo replay`, with the 100 orders loaded correctly | 7650 | 1650 |

- `plan` finds exactly the 8 connected tables. The other 2 are not touched.
- `apply` moves all 8 in **one commit**, so nobody ever reads a half-fixed set of tables.
- `replay` gives the same rows as a pipeline that never had the bad load.

`make test-live` checks all of this on the real stack, row by row. It also sends a commit where only one of the 8 tables is out of date, three times, each with a different table. The catalog refuses it whole every time.

## Why not just use Iceberg's rollback?

Iceberg can roll back one table at a time. You still have to know which tables, to which version, and in what order to build them again. Between the first and the last rollback, readers see a mix. [Nessie](https://projectnessie.org) can take a whole catalog back, but healthy tables go back too.

This tool uses the lineage that Spark records with [OpenLineage](https://openlineage.io): which version of a table was read to make which version of another.

## Requirements

- Docker with about 8 GB of memory
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- `make`

| System | Status |
|---|---|
| macOS | Developed and tested here (Apple M5) |
| Linux | Tested on Ubuntu 24.04 (ARM), in a container with its own Docker Engine. On x86, only the fast tests run (on every push) |
| Windows | Not tested. Use [WSL 2](https://learn.microsoft.com/windows/wsl/install) and clone the project into its own file system, not under `/mnt/c` |

## Quick start

Run every command from the project folder.

Build the tables, then add the bad load. `make up` asks you to accept the terms of [Lakekeeper](https://docs.lakekeeper.io/about/license/), the catalog.

```sh
make up ACCEPT_LAKEKEEPER_TERMS=yes
make demo
make break
make show TABLE=kpi_report
```

You name the bad load. If you don't know its ID, ask for `0`, and the tool lists the real ones. The bad one is the last:

```sh
uv run undo plan demo.raw_orders 0
```

```
REFUSED: 0 is not a snapshot of demo.raw_orders: wrong ID, or it has expired. It has:
  2416221205311990112  2026-12-25 10:08:46 UTC  append
  5077416177076896488  2026-12-25 10:09:31 UTC  append
  3508468239034732892  2026-12-25 10:10:19 UTC  append
```

Plan with that ID. This changes nothing. It prints each table, why it is affected and where it goes back to:

```sh
uv run undo plan demo.raw_orders <the last ID>
```

```
8. demo.kpi_report
   now      858925656073926383
   back to  3956377950583425626  (2026-12-25 10:10:03 UTC)
   why      demo.raw_orders -> demo.clean_orders -> demo.daily_sales -> demo.sales_summary -> demo.kpi_report
```

Take the tables back:

```sh
uv run undo apply plan.json
make show TABLE=kpi_report
```

`apply` ends with the exact command that runs the jobs again. Add the demo's list of jobs to it:

```sh
uv run undo replay plan-<hash>.applied.json --jobs demo/jobs.yaml
make show TABLE=kpi_report
```

`make down` stops everything. `make clean` also deletes the data.

## When something goes wrong

The tool refuses when it is not sure:

| What happens | What it does |
|---|---|
| A table changes, or a job starts to read the bad data, after the plan was made | `apply` refuses and changes nothing |
| The catalog is down | stops, changes nothing |
| The catalog never answers the commit | says `UNKNOWN`. Run `apply` again: it checks what is true first |
| A job fails during `replay` | stops there. The same command continues from that job, or refuses if the job had written only part of its data |
| Ctrl-C during `replay` | lets the running job finish, then stops |
| Ctrl-C twice | leaves at once. The next `replay` refuses until you say, with `--job-ended`, that the job has ended |

The last two matter most. In an early version, Ctrl-C ended `replay` but not the Spark job behind it. Running `replay` again loaded the same 100 orders twice.

It also refuses if a version it needs has expired, or if a table has changes without lineage that it cannot place.

## How it works

```
Spark jobs -> Iceberg tables
     └─ OpenLineage events -> which version was made from which

undo plan    reads the events and the catalog, writes plan.json
undo apply   one commit for all tables, only if each is still where the plan saw it
undo replay  one command per lost job, from a jobs file, oldest first
```

The jobs file is a list of names and commands: see [demo/jobs.yaml](demo/jobs.yaml). The commands run as they are, so treat it like a script.

| File | Does |
|---|---|
| [undo/graph.py](undo/graph.py) | finds the affected tables. No network |
| [undo/catalog.py](undo/catalog.py) | the only file that talks to the catalog |
| [undo/cli.py](undo/cli.py) | the three commands |
| [demo/](demo/) | the example pipeline |

## Limits

- **Finding out that data is bad.** A person names the table and the load.
- **Anything outside the lakehouse:** dashboards, exports, emails already sent.
- **Jobs without lineage.** Spark must send OpenLineage events. The plan warns about versions with no matching event, but a job that only reads bad data and writes elsewhere is invisible.
- **Data that passes through a program's memory,** for example with `collect()`. If a write names no input, and the same Spark app read bad data before, the plan refuses. If the write also names another, clean input, the tool can't tell.
- **Jobs that read an old version by ID or time, or a branch.** Lineage records only the latest version.
- **Good loads on top of the bad one** are undone too. The plan lists them, and `replay` runs them again.
- **One Spark app that does several things** runs again as a whole. The plan warns if that would repeat a good load, and `replay` refuses if no single order of the jobs is right.
- **Something else that writes to a job's table while that job fails** looks like the job's own work to `replay`.
- **`replay` runs today's job on today's source.** Fix the source first. A job that depends on the date it runs may need its own command in the jobs file.
- **Your job command must end when the job ends.** If it only submits work and returns, `replay` sees no new data and stops. If it is killed while the work goes on, check that the job is gone before you replay.
- **A short gap.** A job outside the plan can still copy bad data in the moment before the commit. `apply` refuses if a running job is already known to read it, and looks again afterwards.
- **Old versions must still exist.** If your clean-up jobs expire them within a day, you have a day.
- **Only tested with** Spark, the Lakekeeper catalog, and 10 small tables. Not Delta, Hudi or Airflow.

## Tests

- `make test`: the fast tests, without Docker.
- `make test-stack`: compares the recorded lineage with the real tables. Run it straight after `make demo` on an empty stack.
- `make test-live`: plan, apply and replay on real tables. About 5 minutes. Run `make clean` and `make up` first.

The passwords in this repository are for local use only.

## Versions

Spark 4.0.5, Iceberg 1.12.0, OpenLineage 1.56.0, Lakekeeper 0.15.3, SeaweedFS 4.59, Postgres 17.12, PyIceberg 0.12.0, Python 3.12.

## License

[MIT](LICENSE)
