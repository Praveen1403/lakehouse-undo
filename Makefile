LK = http://localhost:8181/management/v1
RUN = docker compose run --rm -T
DOWNSTREAM = clean_orders customer_totals daily_sales product_sales top_customers sales_summary kpi_report

.PHONY: up down clean demo break show test test-stack test-live

# Lakekeeper must be bootstrapped, which accepts its terms of use (its Apache-2.0 license).
up:
	@test "$(ACCEPT_LAKEKEEPER_TERMS)" = yes || { echo "Read https://docs.lakekeeper.io/about/license/ then run: make up ACCEPT_LAKEKEEPER_TERMS=yes"; exit 1; }
	docker compose up -d --wait postgres seaweedfs lakekeeper
	$(RUN) bucket
	curl -sf $(LK)/info | grep -q '"bootstrapped":true' || curl -sf $(LK)/bootstrap -H 'Content-Type: application/json' -d '{"accept-terms-of-use": true}'
	curl -sf $(LK)/warehouse | grep -q '"name":"demo"' || curl -sf $(LK)/warehouse -H 'Content-Type: application/json' -d @demo/warehouse.json

down:
	docker compose --profile jobs down

# Removes the tables and their events together, so the two never disagree.
clean:
	docker compose --profile jobs down -v
	rm -f events/events.jsonl

# Twice, so every table has an earlier snapshot to go back to.
demo:
	$(RUN) spark sh -c 'sh /demo/run.sh && sh /demo/run.sh'

break:
	$(RUN) -e BAD=1 spark sh /demo/run.sh raw_orders
	$(RUN) spark sh /demo/run.sh $(DOWNSTREAM)

# The rows of one table: make show TABLE=kpi_report. Leaves no lineage event behind.
show:
	@$(RUN) spark /opt/spark/bin/spark-sql --conf spark.sql.catalog.lake.uri=http://lakekeeper:8181/catalog \
		--conf spark.extraListeners= --conf spark.hadoop.hive.cli.print.header=true -e "SELECT * FROM lake.demo.$(TABLE)" 2>/dev/null

# Without Docker.
test:
	uv run pytest -q tests/test_graph.py tests/test_plan.py tests/test_apply.py tests/test_replay.py -k "not running"

# The recorded lineage against the real tables. Needs the stack up after `make demo`.
test-stack:
	uv run pytest -q tests/test_lineage.py tests/test_plan.py -k "running or lineage or recorded_snapshots"

# plan, apply and replay on real tables, about 5 minutes. Needs `make up` on an empty stack (`make clean` first).
test-live:
	uv run python tests/live_undo.py
