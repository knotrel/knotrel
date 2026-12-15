#!/usr/bin/env bash
# Removes the container started by start-test-postgres.sh, with its anonymous
# data volume (the image keeps PGDATA in one; without -v it outlives the container).
set -euo pipefail
for dir in /usr/local/bin /opt/homebrew/bin /Applications/Docker.app/Contents/Resources/bin "$HOME/.docker/bin"; do
  [[ -d "$dir" && ":$PATH:" != *":$dir:"* ]] && PATH="$PATH:$dir"
done
docker rm -f -v "knotrel-pg-test-${1:-18}" >/dev/null 2>&1 || true
