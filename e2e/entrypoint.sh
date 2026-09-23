#!/bin/sh
# The e2e image's entrypoint. hatchet-client reads its token only from
# HATCHET_CLIENT_TOKEN, and the compose stack hands it over as a file (the
# `token` service writes it), so: read the file named by E2E_TOKEN_FILE
# into HATCHET_CLIENT_TOKEN — unless the variable is already set — and
# become the command. `exec`, so the binary receives SIGTERM straight from
# the init process compose puts in front of it (`init: true`).
set -eu
if [ -z "${HATCHET_CLIENT_TOKEN:-}" ] && [ -n "${E2E_TOKEN_FILE:-}" ]; then
  if [ ! -s "$E2E_TOKEN_FILE" ]; then
    echo "e2e-entrypoint: $E2E_TOKEN_FILE is missing or empty" >&2
    exit 1
  fi
  HATCHET_CLIENT_TOKEN=$(cat "$E2E_TOKEN_FILE")
  export HATCHET_CLIENT_TOKEN
fi
exec "$@"
