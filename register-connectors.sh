#!/usr/bin/env bash
# Registers the source and sink connectors with Kafka Connect.
# Run after `docker compose up -d` once the 'connect' service is healthy.
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
for _ in $(seq 1 60); do
  if curl -sf "$CONNECT_URL/connectors" >/dev/null; then break; fi
  sleep 5
done

register() {
  local file="$1"
  local name
  name="$(grep -m1 '"name"' "$file" | sed -E 's/.*"name" *: *"([^"]+)".*/\1/')"
  echo "Registering connector '$name' from $file ..."
  curl -sf -X PUT -H "Content-Type: application/json" \
    --data "$(python3 -c "import json,sys;print(json.dumps(json.load(open(sys.argv[1]))['config']))" "$file")" \
    "$CONNECT_URL/connectors/$name/config" >/dev/null
  echo "  -> done."
}

register "$DIR/connectors/postgres-source.json"
register "$DIR/connectors/oracle-sink.json"

echo
echo "Connector status:"
curl -s "$CONNECT_URL/connectors?expand=status" | python3 -m json.tool
