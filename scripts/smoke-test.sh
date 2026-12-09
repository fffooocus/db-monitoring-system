#!/usr/bin/env bash
# Smoke-тест усієї системи. Запуск після `docker compose up -d --build`:
#   bash scripts/smoke-test.sh
set -uo pipefail

BASE="${BASE:-http://localhost:8080}"
ADMIN_USER="${ADMIN_USERNAME:-admin}"
ADMIN_PASS="${ADMIN_PASSWORD:-admin12345}"
VIEWER_USER="${VIEWER_USERNAME:-viewer}"
VIEWER_PASS="${VIEWER_PASSWORD:-viewer12345}"
JAR=$(mktemp)
FAILED=0

pass() { echo "  [OK]   $1"; }
fail() { echo "  [FAIL] $1"; FAILED=$((FAILED + 1)); }
check() { local name="$1"; shift; if "$@"; then pass "$name"; else fail "$name"; fi; }

# Повторює перевірку до N разів з паузою (дані з'являються не миттєво)
retry() {
  local name="$1" tries="$2"; shift 2
  for _ in $(seq "$tries"); do
    if "$@" >/dev/null 2>&1; then pass "$name"; return 0; fi
    sleep 5
  done
  fail "$name"
}

code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
location() { curl -s -o /dev/null -w '%{redirect_url}' "$@"; }

echo "== Очікування gateway ($BASE)"
for _ in $(seq 40); do
  [ "$(code "$BASE/auth/health")" = "200" ] && break
  sleep 3
done
if [ "$(code "$BASE/auth/health")" != "200" ]; then
  echo "Сервер авторизації не відповідає: HTTP $(code "$BASE/auth/health")"; curl -s "$BASE/auth/health"; echo
  exit 1
fi

echo "== 7. Авторизація"
check "сервер авторизації живий" [ "$(code "$BASE/auth/health")" = "200" ]
check "/grafana/ без входу → редирект на логін" bash -c "[[ '$(location "$BASE/grafana/")' == *'/auth/login'* ]]"
check "/prometheus/ без входу → редирект на логін" bash -c "[[ '$(location "$BASE/prometheus/")' == *'/auth/login'* ]]"
check "/auth/metrics закрито ззовні" [ "$(code "$BASE/auth/metrics")" = "404" ]
check "невірний пароль → 401" [ "$(code -X POST "$BASE/auth/api/token" -H 'Content-Type: application/json' -d "{\"username\":\"$ADMIN_USER\",\"password\":\"wrong-password\"}")" = "401" ]

TOKEN=$(curl -s -X POST "$BASE/auth/api/token" -H 'Content-Type: application/json' \
  -d "{\"username\":\"$ADMIN_USER\",\"password\":\"$ADMIN_PASS\"}" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
check "отримано JWT для admin" [ -n "$TOKEN" ]
AUTH=(-H "Authorization: Bearer $TOKEN")
check "/auth/api/me з токеном" bash -c "curl -s ${AUTH[*]@Q} '$BASE/auth/api/me' | grep -q '\"role\":\"admin\"'"
check "/auth/api/users (admin)" [ "$(code "${AUTH[@]}" "$BASE/auth/api/users")" = "200" ]

VTOKEN=$(curl -s -X POST "$BASE/auth/api/token" -H 'Content-Type: application/json' \
  -d "{\"username\":\"$VIEWER_USER\",\"password\":\"$VIEWER_PASS\"}" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
check "viewer не має доступу до Prometheus (403)" [ "$(code -H "Authorization: Bearer $VTOKEN" "$BASE/prometheus/api/v1/query?query=up")" = "403" ]
check "viewer не має доступу до /auth/api/users (403)" [ "$(code -H "Authorization: Bearer $VTOKEN" "$BASE/auth/api/users")" = "403" ]

check "вхід через форму встановлює cookie" [ "$(code -c "$JAR" -X POST "$BASE/auth/login" -d "username=$ADMIN_USER&password=$ADMIN_PASS&next=/")" = "303" ]
check "портал доступний після входу" bash -c "curl -s -b '$JAR' '$BASE/' | grep -q 'Ви увійшли як'"

echo "== 2-3. Prometheus"
prom() { curl -s "${AUTH[@]}" --get "$BASE/prometheus/api/v1/query" --data-urlencode "query=$1"; }
has_value() { prom "$1" | grep -q '"value"'; }
retry "PostgreSQL доступний (pg_up == 1)" 24 has_value 'pg_up == 1'
for job in postgres generator consumer auth rabbitmq loki tempo grafana prometheus; do
  retry "ціль '$job' у стані UP" 24 has_value "up{job=\"$job\"} == 1"
done
retry "генератор виконує операції з БД" 24 has_value 'sum(app_db_operations_total{status="ok"}) > 10'
retry "метрики таблиць PostgreSQL (n_live_tup)" 24 has_value 'pg_stat_user_tables_n_live_tup{relname="orders"} > 0'
retry "RabbitMQ: повідомлення публікуються" 24 has_value 'sum(app_mq_messages_published_total{status="ok"}) > 0'
retry "RabbitMQ: повідомлення обробляються" 24 has_value 'sum(app_mq_messages_consumed_total{status="ok"}) > 0'
retry "правила алертів завантажено" 6 bash -c "curl -s ${AUTH[*]@Q} '$BASE/prometheus/api/v1/rules' | grep -q PostgresDown"
retry "Tempo пише service graph у Prometheus" 24 has_value 'traces_service_graph_request_total'
for m in pg_stat_activity_count pg_locks_count pg_stat_database_xact_commit pg_database_size_bytes pg_stat_user_tables_n_dead_tup rabbitmq_queue_messages_ready app_orders_by_status app_mq_end_to_end_latency_seconds_bucket auth_login_attempts_total traces_spanmetrics_latency_bucket; do
  retry "метрика для дашбордів: $m" 12 has_value "count($m) > 0"
done

echo "== 4. Grafana"
G="$BASE/grafana"
check "Grafana health" bash -c "curl -s -b '$JAR' '$G/api/health' | grep -q '\"database\": *\"ok\"'"
check "користувач у Grafana = admin з роллю Admin" bash -c "curl -s -b '$JAR' '$G/api/user' | grep -q '\"login\":\"$ADMIN_USER\"' && curl -s -b '$JAR' '$G/api/user/orgs' | grep -q '\"role\":\"Admin\"'"
for uid in pg-overview app-overview logs-traces; do
  check "дашборд $uid завантажено" [ "$(code -b "$JAR" "$G/api/dashboards/uid/$uid")" = "200" ]
done
for ds in prometheus loki tempo; do
  check "джерело даних $ds налаштовано" [ "$(code -b "$JAR" "$G/api/datasources/uid/$ds")" = "200" ]
done

echo "== 5. Loki (логи)"
loki_has() { curl -s -b "$JAR" --get "$G/api/datasources/proxy/uid/loki/loki/api/v1/query_range" \
  --data-urlencode "query=$1" --data-urlencode "limit=5" | grep -q '"values":\[\['; }
for svc in generator consumer auth; do
  retry "є логи сервісу $svc" 24 loki_has "{job=\"python-app\", service=\"$svc\"}"
done
retry "логи містять trace_id" 12 loki_has '{service="generator"} |= "trace_id"'

echo "== 6. Tempo (трейси)"
tempo_has() { curl -s -b "$JAR" --get "$G/api/datasources/proxy/uid/tempo/api/search" \
  --data-urlencode "q=$1" --data-urlencode "limit=5" | grep -q '"traceID"'; }
retry "є трейси генератора" 24 tempo_has '{resource.service.name="generator"}'
retry "є трейси споживача (контекст пройшов через RabbitMQ)" 24 tempo_has '{resource.service.name="consumer"}'
retry "є трейси сервера авторизації" 24 tempo_has '{resource.service.name="auth"}'

echo "== 0, 1, 9. Дані в БД"
sql() { docker compose exec -T postgres psql -U "${POSTGRES_USER:-shop}" -d shop -tAc "$1"; }
check "замовлення створюються" bash -c "[ \"\$(docker compose exec -T postgres psql -U '${POSTGRES_USER:-shop}' -d shop -tAc 'select count(*) from orders')\" -gt 0 ]"
check "consumer записує події в event_log" bash -c "[ \"\$(docker compose exec -T postgres psql -U '${POSTGRES_USER:-shop}' -d shop -tAc 'select count(*) from event_log')\" -gt 0 ]"
echo "  orders=$(sql 'select count(*) from orders')  event_log=$(sql 'select count(*) from event_log')  customers=$(sql 'select count(*) from customers')"

rm -f "$JAR"
echo
if [ "$FAILED" -eq 0 ]; then echo "УСІ ПЕРЕВІРКИ ПРОЙДЕНО"; else echo "НЕ ПРОЙДЕНО ПЕРЕВІРОК: $FAILED"; fi
exit "$FAILED"
