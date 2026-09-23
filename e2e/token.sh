#!/bin/sh
# Issues an API token for hatchet-lite's default tenant and leaves it in
# /token/hatchet.token for the worker and the check.
#
# Runs in the hatchet-lite image (Alpine, /bin/sh) as the compose service
# `token`, with the engine's /config mounted read-only, so the token is
# signed with the keys the engine generated on first boot, and with the
# engine's own environment, so its address claims are the ones a container
# on the compose network can reach (hatchet:7077, http://hatchet:8888).
#
# `token create` only succeeds once the engine has seeded the tenant, which
# is later than its healthcheck turns healthy, so this retries: every 2 s,
# at most 60 times.
#
# The JWT is the line that starts with `ey`, not necessarily the last one:
# v0.80.0 logs `cleaning up server config` after it.
set -u
tenant=707d0855-80ab-4e1f-a156-f1c4546cbf52
attempt=1
out=""
while [ "$attempt" -le 60 ]; do
  out=$(/hatchet-admin token create --config /config --tenant-id "$tenant" 2>&1)
  jwt=$(printf '%s\n' "$out" | grep '^ey' | tail -n 1)
  case "$jwt" in
    ey*)
      printf '%s' "$jwt" > /token/hatchet.token.tmp
      chmod 0644 /token/hatchet.token.tmp
      mv /token/hatchet.token.tmp /token/hatchet.token
      echo "token: issued on attempt $attempt"
      exit 0
      ;;
  esac
  attempt=$((attempt + 1))
  sleep 2
done
echo "token: no token after 60 attempts; the last output was:" >&2
printf '%s\n' "$out" >&2
exit 1
