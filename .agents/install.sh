#!/usr/bin/env bash
set -euo pipefail

sed -i '/case \$- in/,/esac/d' "$HOME/.bashrc" 2>/dev/null || true

mkdir -p "$HOME/.local/bin"
if ! grep -qxF 'export PATH="$HOME/.local/bin:$PATH"' "$HOME/.bashrc" 2>/dev/null; then
  echo 'export PATH="$HOME/.local/bin:$PATH"' >> "$HOME/.bashrc"
fi
export PATH="$HOME/.local/bin:$PATH"

PG_URL='postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable'
PG_EXPORT="export BOWL_TEST_DATABASE_URL=\"$PG_URL\""
if ! grep -qxF "$PG_EXPORT" "$HOME/.bashrc" 2>/dev/null; then
  echo "$PG_EXPORT" >> "$HOME/.bashrc"
fi
export BOWL_TEST_DATABASE_URL="$PG_URL"

git config core.hooksPath .githooks

SQLC_VERSION="v1.31.1"
if [ "$(sqlc version 2>/dev/null || true)" != "$SQLC_VERSION" ]; then
  case "$(uname -m)" in
    x86_64) sqlc_arch="amd64" ;;
    aarch64|arm64) sqlc_arch="arm64" ;;
    *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
  esac
  curl -fsSL "https://downloads.sqlc.dev/sqlc_${SQLC_VERSION#v}_linux_${sqlc_arch}.tar.gz" \
    | tar -xz -C "$HOME/.local/bin" sqlc
fi

if ! command -v ast-grep >/dev/null 2>&1; then
  pipx install ast-grep-cli
fi

if docker ps -a --format '{{.Names}}' | grep -qx 'bowl-postgres'; then
  docker start bowl-postgres >/dev/null
else
  docker run -d \
    --name bowl-postgres \
    --restart unless-stopped \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    -p 127.0.0.1:5432:5432 \
    postgres:17-alpine >/dev/null
fi

for _ in $(seq 1 30); do
  if docker exec bowl-postgres pg_isready -U postgres >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
docker exec bowl-postgres pg_isready -U postgres >/dev/null

go mod download
