#!/usr/bin/env bash
# End-to-end run of three business days through the nightly load.
#
#   day 1  full load of the generated history                      must pass
#   day 2  incremental load of one day of changes                  must pass
#   day 3  a payment takes a claim past its cap                    the quality gate must stop it
#
# Usage: scripts/e2e.sh files   claims tables read from CSV snapshots
#        scripts/e2e.sh jdbc    claims tables read from SQL Server; needs CLAIMS_DB_URL,
#                               CLAIMS_DB_USER, CLAIMS_DB_PASSWORD and SQLSERVER_CONTAINER
#                               (the Docker container to run sqlcmd in)
# Run it inside the project environment: uv run --extra spark bash scripts/e2e.sh files
set -euo pipefail

MODE="${1:-files}"
DATA="${DATA_DIR:-data}"
REPORTS="${REPORT_DIR:-reports}"
GATE_FAILED=2

run_sql() {
  # Runs a T-SQL script with the sqlcmd that ships inside the SQL Server container.
  local database="$1" script="$2"
  docker cp "$script" "$SQLSERVER_CONTAINER:/tmp/script.sql"
  docker exec "$SQLSERVER_CONTAINER" /opt/mssql-tools18/bin/sqlcmd \
    -C -b -S localhost -U "$CLAIMS_DB_USER" -P "$CLAIMS_DB_PASSWORD" -d "$database" \
    -i /tmp/script.sql
}

nightly() {
  warranty-lakehouse nightly --landing "$DATA/landing" --tables "$DATA/lakehouse/Tables" \
    --report-dir "$REPORTS" --claims-source "$MODE"
}

rm -rf "$DATA" "$REPORTS"
if [ "$MODE" = "jdbc" ]; then
  run_sql master sqlserver/schema.sql
fi

for day in 1 2 3; do
  echo "::group::Day $day"
  warranty-lakehouse generate --out "$DATA" --batch "$day"
  if [ "$MODE" = "jdbc" ]; then
    run_sql warranty_claims "$DATA/sqlserver/batch_$day.sql"
  fi
  status=0
  nightly || status=$?
  echo "::endgroup::"
  if [ "$day" -lt 3 ] && [ "$status" -ne 0 ]; then
    echo "Day $day should have passed, exit code $status" >&2
    exit 1
  fi
  if [ "$day" -eq 3 ] && [ "$status" -ne "$GATE_FAILED" ]; then
    echo "The quality gate should have stopped day 3 (exit $GATE_FAILED), exit code $status" >&2
    exit 1
  fi
done

echo "Days 1 and 2 loaded and reconciled; the gate stopped day 3 as expected."
