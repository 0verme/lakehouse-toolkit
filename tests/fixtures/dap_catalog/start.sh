#!/usr/bin/env bash
# Starts only new loopback fixture containers. Never use with existing databases.
set -euo pipefail
cd "$(dirname "$0")"
for name in DAP_SOURCE_PG_PASSWORD DAP_SOURCE_MY_PASSWORD; do
  [[ ${!name:-} =~ ^[a-f0-9]{24,}$ ]] || { echo "Set $name to a random hex value" >&2; exit 1; }
done
for name in dap894-source-pg dap894-source-my; do
  if docker container inspect "$name" >/dev/null 2>&1; then
    echo "Fixture container already exists: $name" >&2; exit 1
  fi
done
docker run -d --name dap894-source-pg -p 127.0.0.1:55494:5432 \
  -e POSTGRES_PASSWORD="$(openssl rand -hex 24)" -e POSTGRES_DB=demo_retail postgres:16
docker run -d --name dap894-source-my -p 127.0.0.1:53394:3306 \
  -e MYSQL_ROOT_PASSWORD="$(openssl rand -hex 24)" mysql:8.4
wait_for() {
  for ((attempt=1; attempt<=90; attempt++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo 'Fixture database did not become ready' >&2; return 1
}
wait_for docker exec dap894-source-pg pg_isready -h 127.0.0.1 -U postgres -d demo_retail
wait_for docker exec dap894-source-my sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h 127.0.0.1 -e "SELECT 1"'
{
  printf "CREATE ROLE demo_catalog LOGIN PASSWORD '%s';\n" "$DAP_SOURCE_PG_PASSWORD"
  while IFS= read -r line; do printf '%s\n' "$line"; done < postgresql.sql
} | docker exec -i dap894-source-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d demo_retail
{
  printf "CREATE USER 'demo_catalog'@'%%' IDENTIFIED BY '%s';\n" "$DAP_SOURCE_MY_PASSWORD"
  printf "CREATE USER 'demo_partial'@'%%' IDENTIFIED BY '%s';\n" "$DAP_SOURCE_MY_PASSWORD"
  while IFS= read -r line; do printf '%s\n' "$line"; done < mysql.sql
} | docker exec -i dap894-source-my sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --default-character-set=utf8mb4'
