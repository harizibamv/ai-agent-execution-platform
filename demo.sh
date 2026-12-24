#!/usr/bin/env bash
# Shows one run from complaint to refund, while its worker is killed. It needs Docker and curl, uses only
# invented data and calls no paid service.
set -euo pipefail
cd "$(dirname "$0")"
export FAKE_LATENCY=4s # a slow model leaves time to kill the worker

API=http://127.0.0.1:18000
CUSTOMER="demo$RANDOM"
ORDER="ord_late90_${CUSTOMER}_1" # the fake order service answers: 90 minutes late, Rs 1,400
EVENTS=$(mktemp)
VICTIM=''

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
fail() { echo "FAILED: $*" >&2; exit 1; }
finish() {
  if [ -n "$VICTIM" ]; then docker start "$VICTIM" >/dev/null || true; fi
  rm -f "$EVENTS"
}
trap finish EXIT
token() { docker compose run --rm --no-deps -T api token -tenant demo -user "$1" -role "$2" 2>/dev/null | tr -d '\r'; }
field() { sed -n "s/.*\"$1\":\"\([^\"]*\)\".*/\1/p"; }
sql() { docker compose exec -T postgres psql -U postgres -d agentplatform -Atc "$1" | tr -d '\r'; }
wait_for() { # seconds, description, command
  local end=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do
    [ $SECONDS -lt $end ] || fail "$what did not happen in time"
    sleep 0.2
  done
}
ready() { curl -sf -m 2 "$API/readyz" >/dev/null; }
seen() { grep -q "$1" "$EVENTS"; }
follow() { # prints the event names of the run as they arrive
  curl -sN -m 180 -H "Authorization: Bearer $CUSTOMER_TOKEN" "$API/api/v1/executions/$ID/events" |
    while IFS= read -r line; do
      case $line in event:*) echo "${line#event: }" >>"$EVENTS"; echo "  $(date +%T)  ${line#event: }" ;; esac
    done
}

say '1. Start the platform (the first build takes a few minutes)'
docker compose up -d --build --quiet-pull >/dev/null 2>&1 || fail 'docker compose up; run it by hand to see why'
wait_for 90 'the API' ready
CUSTOMER_TOKEN=$(token "$CUSTOMER" customer)
LEAD_TOKEN=$(token lead_1 support_lead)

say '2. A customer complains about an order that came 90 minutes late'
ANSWER=$(curl -s -m 10 -X POST "$API/api/v1/executions" -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Idempotency-Key: $ORDER" -H 'Content-Type: application/json' \
  -d "{\"agent\":\"support-resolution\",\"input\":{\"order_id\":\"$ORDER\",\"message\":\"My order came very late.\"}}")
echo "  $ANSWER"
ID=$(echo "$ANSWER" | field execution_id)
[ -n "$ID" ] || fail 'the run was not accepted'

say '3. Watch its events'
follow &
STREAM=$!
wait_for 60 'the plan' seen plan.created
wait_for 60 'reading the order' seen tool.succeeded

say '4. Kill the worker that holds the run'
OWNER=$(sql "SELECT lease_owner FROM executions WHERE id = '$ID'")
[ -n "$OWNER" ] || fail 'no worker holds the run'
for container in $(docker compose ps -q worker); do
  if docker logs "$container" 2>&1 | grep -q "\"worker\":\"$OWNER\""; then VICTIM=$container; fi
done
[ -n "$VICTIM" ] || fail 'the worker was not found'
docker kill --signal KILL "$VICTIM" >/dev/null
echo "  killed $(docker inspect -f '{{.Name}}' "$VICTIM" | tr -d /). Its lease ends within 15 s, then the other worker continues."
wait_for 60 'the recovery' seen execution.recovered
wait_for 60 'the approval request' seen approval.requested
NEXT=$(sql "SELECT string_agg(DISTINCT worker, ' ') FROM execution_steps WHERE execution_id = '$ID'" | wc -w)
[ "$NEXT" -eq 2 ] || fail 'the run was not continued by a second worker'
echo '  steps of this run were done by 2 different workers'

say '5. A support lead approves the refund of Rs 700'
APPROVAL=$(curl -s -m 10 "$API/api/v1/approvals?state=REQUESTED&limit=100" -H "Authorization: Bearer $LEAD_TOKEN" |
  sed 's/{"approval_id"/\n&/g' | grep "$ID") || fail 'the approval was not found'
echo "  $(echo "$APPROVAL" | sed -n 's/.*\("args":{[^}]*}\).*/\1/p')"
STATUS=$(curl -s -m 10 -w '\n%{http_code}' -X POST "$API/api/v1/approvals/$(echo "$APPROVAL" | field approval_id)/decision" \
  -H "Authorization: Bearer $LEAD_TOKEN" -H 'Content-Type: application/json' \
  -d "{\"decision\":\"approve\",\"args_hash\":\"$(echo "$APPROVAL" | field args_hash)\",\"reason\":\"The delay is confirmed\"}" | tail -n 1)
[ "$STATUS" = 200 ] || fail "the decision was answered with $STATUS"
wait "$STREAM" || true
seen execution.completed || fail 'the run did not complete'

say '6. Ask the payment service what it really paid for this order'
REFUNDS=$(curl -s -m 10 http://127.0.0.1:18020/refunds | sed 's/{"id"/\n&/g' | grep "\"$ORDER\"" || true)
echo "  $REFUNDS"
[ "$(echo "$REFUNDS" | grep -c '"amount_paise":70000')" -eq 1 ] && [ "$(echo "$REFUNDS" | wc -l)" -eq 1 ] || fail 'expected exactly one refund of Rs 700'

say 'Exactly one refund, although the worker was killed.'
TRACE=$(sql "SELECT split_part(traceparent, '-', 2) FROM executions WHERE id = '$ID'")
echo "  The whole run in one trace: http://127.0.0.1:18050/trace/$TRACE"
echo '  Dashboard: http://127.0.0.1:18040    API documentation: http://127.0.0.1:18000/docs'
echo '  Stop everything: docker compose down (add --volumes to delete the data)'
