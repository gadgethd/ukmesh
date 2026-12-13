#!/bin/sh
set -eu

# Keep runtime-created session and observer files private to the service group.
# The upstream server uses atomic replacements, so the process umask must
# enforce the same mode on every rewrite rather than only at volume init.
umask 027

# The stock UKMesh radio check advertises the public #ukmeshtest channel.
# Use the firmware's public hashtag convention unless the operator configured
# a custom channel. An unrelated "test" entry must never select this channel.
if [ "${TEST_CHANNEL_NAME:-}" = ukmeshtest ] &&
   [ -z "${TEST_CHANNEL_SECRET:-}${TEST_CHANNEL_SECRET_SOURCE_NAME:-}${TEST_CHANNEL_HASH:-}" ]; then
  TEST_CHANNEL_SECRET=$(node -e '
    const { createHash } = require("node:crypto");
    process.stdout.write(createHash("sha256").update("#" + process.env.TEST_CHANNEL_NAME)
      .digest("hex").slice(0, 32));
  ')
  export TEST_CHANNEL_SECRET
fi

if [ -z "${TEST_CHANNEL_SECRET:-}" ] && [ -n "${MESHCORE_CHANNEL_SECRETS:-}" ]; then
  wanted_name=$(printf '%s' "${TEST_CHANNEL_NAME:-health-check}" | tr '[:upper:]' '[:lower:]')
  secret_source_name=$(printf '%s' "${TEST_CHANNEL_SECRET_SOURCE_NAME:-}" | tr '[:upper:]' '[:lower:]')
  old_ifs=$IFS
  IFS=,

  for channel_entry in $MESHCORE_CHANNEL_SECRETS; do
    channel_entry=$(printf '%s' "$channel_entry" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
    [ -n "$channel_entry" ] || continue

    case "$channel_entry" in
      *:*)
        channel_name=${channel_entry%%:*}
        channel_secret=${channel_entry#*:}
        ;;
      *)
        channel_name=${channel_entry}
        channel_secret=${channel_entry}
        ;;
    esac

    normalized_name=$(printf '%s' "$channel_name" | tr '[:upper:]' '[:lower:]')
    if [ "$normalized_name" = "$wanted_name" ] || { [ -n "$secret_source_name" ] && [ "$normalized_name" = "$secret_source_name" ]; }; then
      export TEST_CHANNEL_SECRET=$channel_secret
      break
    fi
  done

  IFS=$old_ifs
fi

exec "$@"
