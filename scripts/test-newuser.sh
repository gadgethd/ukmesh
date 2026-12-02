#!/usr/bin/env bash

set -Eeuo pipefail

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
readonly NODE_A='A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1'
readonly NODE_B='B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2B2'
readonly NODE_C="$(printf 'C3%.0s' {1..32})"

unset OWNER_DATABASE_URL OWNER_MQTT_USERNAME_MAP OWNER_AUTH_INVENTORY_BASELINE_PATH
unset OWNER_BASELINE_CONTAINER OWNER_BASELINE_EXPORT_DIR OWNER_BASELINE_NETWORK OWNER_BASELINE_MOSQUITTO
test_root="$(mktemp -d)"
cleanup() {
  local status=$?
  if (( status == 0 )); then
    rm -rf -- "$test_root"
  else
    printf 'newuser test artifacts retained at %s\n' "$test_root" >&2
  fi
}
trap cleanup EXIT
mkdir -p "$test_root/bin"

cat >"$test_root/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -Eeuo pipefail

if [[ ${1:-} == inspect ]]; then
  if [[ $* == *State.Running* ]]; then
    printf 'true\n'
  elif [[ $* == *State.Health* && ${FAKE_FAIL_STAGE:-} == final-health ]] &&
       grep -q '^OWNER_AUTH_INVENTORY_BASELINE_PATH=.*/owner-grants-' "$NEWUSER_REPO_DIR/.env"; then
    echo dead
  elif [[ $* == *State.Status* ]]; then
    printf 'running\n'
  elif [[ $# == 2 ]]; then
    printf '[{"Config":{"Env":["%s"]}}]\n' "$(cat "$NEWUSER_REPO_DIR/active-map")"
  elif [[ $* == *Config.Image* ]]; then
    echo fixture-image
  elif [[ $* == *NetworkSettings.Networks* ]]; then
    echo fixture-network
  elif [[ $* == *'/owner-auth-inventory'* ]]; then
    echo "$NEWUSER_REPO_DIR/inventory"
  elif [[ $* == *'/mosquitto/config'* ]]; then
    echo "$NEWUSER_REPO_DIR/mosquitto"
  else
    printf 'healthy\n'
  fi
  exit 0
fi

if [[ ${1:-} == compose ]]; then
  case "$*" in
    *'ps -q mosquitto') printf 'infra-mosquitto-id\n' ;;
    *'ps -q timescaledb') printf 'infra-timescaledb-id\n' ;;
    *' config --environment')
      printf 'OWNER_DATABASE_URL=%s\n' "${OWNER_DATABASE_URL:-$(sed -n 's/^OWNER_DATABASE_URL=//p' .env)}"
      ;;
    *' config --format json backend')
      [[ ${FAKE_FAIL_STAGE:-} != compose-preflight ]]
      url=${OWNER_DATABASE_URL:-$(sed -n 's/^OWNER_DATABASE_URL=//p' .env)}
      printf '{"services":{"backend":{"environment":{"OWNER_DATABASE_URL":"%s"}}}}\n' "${url:-${FAKE_COMPOSE_DEFAULT:-}}"
      ;;
    *' up -d --no-build --no-deps backend')
      grep -Eq '^OWNER_AUTH_INVENTORY_BASELINE_PATH=.*/owner-grants-.*-rebaseline.json$' .env
      echo BASELINE_RECREATE >>"$FAKE_DOCKER_LOG"
      [[ ${FAKE_FAIL_STAGE:-} != baseline-recreate ]]
      ;;
    *' up -d --no-deps backend')
      echo COMPOSE_BACKEND >>"$FAKE_DOCKER_LOG"
      grep '^OWNER_MQTT_USERNAME_MAP=' .env > active-map
      if [[ -s $FAKE_DB_STATE_FILE ]] && grep -Fq "$(cat "$FAKE_DB_STATE_FILE")=" active-map; then
        username="$(cat "$FAKE_DB_STATE_FILE")"
        mapping="$(sed 's/^OWNER_MQTT_USERNAME_MAP=//' active-map | tr ',' '\n' | grep -F "$username=")"
        IFS='|' read -r -a keys <<<"${mapping#*=}"
        printf 'user %s\n' "$username" > acl
        for key in "${keys[@]}"; do
          [[ $key =~ ^[A-F0-9]{64}$ ]]
          if ! grep -Fxqs "$username=$key" grant; then
            echo "GRANT_WRITE $username $key" >>"$FAKE_DOCKER_LOG"
            echo "$username=$key" >> grant
          fi
          for suffix in packets status neighbors neighbours; do
            printf 'topic write meshcore/+/%s/%s\n' "$key" "$suffix" >> acl
          done
        done
      else
        rm -f acl grant
      fi
      ;;
    *) printf 'unexpected docker compose invocation: %s\n' "$*" >&2; exit 1 ;;
  esac
  exit 0
fi

if [[ ${1:-} == run ]]; then
  # The real helper passes its snapshot of the *running* backend environment.
  while [[ $1 != --env-file ]]; do shift; done
  cmp "$2" "$NEWUSER_REPO_DIR/active-map"
  case ${!#} in
    --export=*)
      [[ -s $NEWUSER_REPO_DIR/grant && -s $NEWUSER_REPO_DIR/acl ]]
      echo BASELINE_EXPORT >>"$FAKE_DOCKER_LOG"
      echo '{}' >"$NEWUSER_REPO_DIR/inventory/$(basename -- "${!#}")"
      echo '{}'
      ;;
    --baseline=*)
      [[ -f $NEWUSER_REPO_DIR/inventory/$(basename -- "${!#}") ]]
      echo BASELINE_VALIDATE >>"$FAKE_DOCKER_LOG"
      if [[ ${FAKE_FAIL_STAGE:-} == baseline-validate ]]; then echo '{}'
      else echo '{"baselineValidation":{"ok":true}}'; fi
      ;;
    *) exit 2 ;;
  esac
  exit 0
fi

if [[ ${1:-} == logs ]]; then
  if [[ -n ${FAKE_DISCOVERY_WAIT_MARKER:-} ]]; then
    : >"$FAKE_DISCOVERY_WAIT_MARKER"
  fi
  if [[ -n ${FAKE_DISCOVERY_RELEASE:-} && -e $FAKE_DISCOVERY_RELEASE ]]; then
    printf "New client connected from 127.0.0.1:1234 as meshcore_%s_1 (p2, c1, k60, u'%s').\n" \
      "$FAKE_DISCOVERY_NODE" "$FAKE_DISCOVERY_USERNAME"
  fi
  exit 0
fi

[[ ${1:-} == exec ]] || { printf 'unexpected docker invocation: %s\n' "$*" >&2; exit 1; }

if [[ $* == *'http://127.0.0.1:3000/'* ]]; then
  echo "HTTP ${!#}" >>"$FAKE_DOCKER_LOG"
  if [[ ${!#} == */readyz ]]; then
    if grep -qx 'OWNER_AUTH_INVENTORY_BASELINE_PATH=/owner-auth-inventory/original.json' "$NEWUSER_REPO_DIR/.env"; then
      [[ ${FAKE_FAIL_STAGE:-} != unhealthy && ! -e $NEWUSER_REPO_DIR/grant ]]
    else
      [[ -s $NEWUSER_REPO_DIR/grant ]]
      grep -qx BASELINE_RECREATE "$FAKE_DOCKER_LOG"
    fi
  fi
  exit 0
fi

# Never put the generated broker password into test logs.
if [[ $* == *'NEWUSER_MQTT_PASSWORD='* ]]; then
  printf 'VERIFY_BROKER_LOGIN\n' >>"$FAKE_DOCKER_LOG"
  exit 0
fi

if [[ $* == *'mosquitto_passwd -b '* ]]; then
  username="${!#}"
  printf 'CREDENTIAL_CREATE %s\n' "$username" >>"$FAKE_DOCKER_LOG"
  : >"$FAKE_CREDENTIAL_FILE"
  [[ ${FAKE_FAIL_STAGE:-} != credential ]] || exit 1
  exit 0
fi

if [[ $* == *'mosquitto_passwd -D '* ]]; then
  username="${!#}"
  printf 'CREDENTIAL_DELETE %s\n' "$username" >>"$FAKE_DOCKER_LOG"
  rm -f -- "$FAKE_CREDENTIAL_FILE"
  exit 0
fi

if [[ $* == *'while IFS=: read'* ]]; then
  username="${!#}"
  if [[ ",${FAKE_EXISTING_USERS:-}," == *",${username},"* ]]; then
    exit 0
  fi
  exit 1
fi

if [[ $* == *'/mosquitto/config/acl'* ]]; then
  if [[ $* == *'node_id='* ]]; then
    printf 'ACL_READBACK\n' >>"$FAKE_DOCKER_LOG"
    if [[ -s $FAKE_DB_STATE_FILE ]]; then
      while [[ $1 != awk ]]; do shift; done
      set -- "${@:1:$#-1}" "$NEWUSER_REPO_DIR/acl"
      "$@"
    fi
    [[ ${FAKE_FAIL_STAGE:-} != acl ]]
    exit $?
  fi
  printf 'ACL_PRECHECK\n' >>"$FAKE_DOCKER_LOG"
  exit 1
fi

sql=''
if [[ " $* " == *' -i '* ]]; then
  sql="$(cat)"
  printf 'SQL %s\n' "$sql" >>"$FAKE_DOCKER_LOG"
fi

mqtt_username=''
node_ids=''
for argument in "$@"; do
  case $argument in
    mqtt_username=*) mqtt_username=${argument#*=} ;;
    node_ids=*) node_ids=${argument#*=} ;;
  esac
done

if [[ $* == *' psql '* ]]; then
  while [[ $1 != -d ]]; do shift; done
  if [[ $sql != *'core.node_identity_nodes'* ]]; then
    echo "OWNER_DSN $2" >>"$FAKE_DOCKER_LOG"
    [[ $2 == "${FAKE_EXPECTED_DSN:-postgresql:///meshcore}" ]]
    [[ ${PGPASSWORD:-} == "${FAKE_EXPECTED_PASSWORD:-}" ]]
  fi
  if [[ $sql == *'SELECT COALESCE('*'FROM core.owner_accounts'* ]]; then
    if [[ ",${FAKE_EXISTING_DB_USERS:-}," == *",${mqtt_username},"* ]] ||
       { [[ -s $FAKE_DB_STATE_FILE ]] && grep -Fxq "$mqtt_username" "$FAKE_DB_STATE_FILE"; }; then
      printf 'active\n'
    else
      printf 'missing\n'
    fi
  elif [[ $sql == *'SELECT COUNT(*)'*'JOIN core.owner_accounts'* ]]; then
    if [[ ${FAKE_FAIL_STAGE:-} == database-readback ]]; then echo 0
    elif [[ -s $FAKE_DB_STATE_FILE ]]; then
      IFS=',' read -r -a keys <<<"$node_ids"
      for key in "${keys[@]}"; do grep -Fxq "$mqtt_username=$key" "$NEWUSER_REPO_DIR/grant"; done
      echo "${#keys[@]}"
    else echo 1; fi
  elif [[ $sql == *'SELECT COUNT(*) FROM core.owner_account_nodes'* ]]; then
    printf '0\n'
  elif [[ $sql == "INSERT INTO core.owner_accounts (mqtt_username) VALUES (:'mqtt_username');" ]]; then
    if [[ ${FAKE_FAIL_STAGE:-} == concurrent-insert ]]; then
      echo concurrent-owner >"$FAKE_DB_STATE_FILE"
      exit 1
    fi
    [[ ! -e $FAKE_DB_STATE_FILE ]]
    printf '%s\n' "$mqtt_username" >"$FAKE_DB_STATE_FILE"
    echo "ACCOUNT_CREATE $mqtt_username" >>"$FAKE_DOCKER_LOG"
  elif [[ $sql == *'INSERT INTO core.owner_account_nodes'* ]]; then
    printf 'DB_WRITE %s\n' "$mqtt_username" >>"$FAKE_DOCKER_LOG"
    [[ ${FAKE_FAIL_STAGE:-} != environment ]] || exit 1
    : >"$FAKE_DB_STATE_FILE"
    [[ ${FAKE_FAIL_STAGE:-} != db ]] || exit 1
  elif [[ $sql == *'node_identity_nodes'* ]]; then
    printf '0\n'
  elif [[ $sql == *'DELETE FROM core.owner_accounts'* || $sql == *'DELETE FROM core.owner_account_nodes'* ]]; then
    printf 'DB_ROLLBACK %s\n' "$mqtt_username" >>"$FAKE_DOCKER_LOG"
    rm -f -- "$FAKE_DB_STATE_FILE"
  else
    echo 'unexpected SQL in newuser test' >&2
    exit 2
  fi
  exit 0
fi

# SIGHUP, health probes, and all other fake exec operations succeed.
exit 0
EOF
chmod +x "$test_root/bin/docker"

init_sandbox() {
  local name=$1
  local initial_map=$2
  SANDBOX="$test_root/$name"
  mkdir -p "$SANDBOX/repo" "$SANDBOX/infra"
  touch "$SANDBOX/infra/docker-compose.yml"
  printf 'OWNER_MQTT_USERNAME_MAP=%s\n' "$initial_map" >"$SANDBOX/repo/.env"
  : >"$SANDBOX/docker.log"
  export FAKE_DOCKER_LOG="$SANDBOX/docker.log"
  export FAKE_CREDENTIAL_FILE="$SANDBOX/credential-state"
  export FAKE_DB_STATE_FILE="$SANDBOX/db-state"
}

run_newuser() {
  local sandbox=$1
  local output=$2
  local existing_users=$3
  local existing_db_users=$4
  local fail_stage=$5
  shift 5
  PATH="$test_root/bin:$PATH" \
  NEWUSER_REPO_DIR="$sandbox/repo" \
  MESHCORE_INFRA_PROJECT_DIR="$sandbox/infra" \
  TMPDIR="$sandbox" \
  NEWUSER_DISCOVERY_POLL_SECONDS=0.05 \
  FAKE_EXISTING_USERS="$existing_users" \
  FAKE_EXISTING_DB_USERS="$existing_db_users" \
  FAKE_FAIL_STAGE="$fail_stage" \
  FAKE_DISCOVERY_WAIT_MARKER="${sandbox}/discovery-waiting" \
  FAKE_DISCOVERY_RELEASE="${sandbox}/discovery-release" \
  FAKE_DISCOVERY_NODE="$NODE_B" \
  FAKE_DISCOVERY_USERNAME=charlie \
    bash "$SCRIPT_DIR/newuser.sh" "$@" >"$output" 2>&1
}

assert_file_contains() {
  local file=$1
  local text=$2
  grep -Fq -- "$text" "$file" \
    || { printf 'expected %s to contain: %s\n' "$file" "$text" >&2; exit 1; }
}

# Supplied fingerprints and passive broker logs are evidence, never a grant.
init_sandbox unconfirmed-explicit "alice=${NODE_A}"
run_newuser "$SANDBOX" "$SANDBOX/output.log" alice alice '' dave "$NODE_B"
[[ $(<"$SANDBOX/repo/.env") == "OWNER_MQTT_USERNAME_MAP=alice=${NODE_A}" ]]
assert_file_contains "$SANDBOX/output.log" 'No owner grant was written'
if grep -Eq '^(DB_WRITE|CREDENTIAL_CREATE|COMPOSE_BACKEND)' "$SANDBOX/docker.log"; then
  printf 'unconfirmed explicit key mutated owner or broker state\n' >&2
  exit 1
fi

init_sandbox unconfirmed-discovery "alice=${NODE_A}"
: >"$SANDBOX/discovery-release"
run_newuser "$SANDBOX" "$SANDBOX/output.log" 'alice,charlie' alice '' --watch --timeout 2 charlie
[[ $(<"$SANDBOX/repo/.env") == "OWNER_MQTT_USERNAME_MAP=alice=${NODE_A}" ]]
assert_file_contains "$SANDBOX/output.log" "$NODE_B"
assert_file_contains "$SANDBOX/output.log" 'No owner grant was written'
if grep -Eq '^(DB_WRITE|COMPOSE_BACKEND)' "$SANDBOX/docker.log"; then
  printf 'broker log discovery created an unconfirmed owner grant\n' >&2
  exit 1
fi

# Linking a node preserves the current map and existing broker password.
init_sandbox link "alice=${NODE_A},bob=${NODE_C}"
run_newuser "$SANDBOX" "$SANDBOX/output.log" 'alice' 'alice' '' --link --confirm-owner-grant "$NODE_B" alice "$NODE_B"
expected_map="OWNER_MQTT_USERNAME_MAP=alice=${NODE_A},bob=${NODE_C},alice=${NODE_B}"
[[ $(<"$SANDBOX/repo/.env") == "$expected_map" ]] \
  || { printf 'unexpected owner map: %s\n' "$(<"$SANDBOX/repo/.env")" >&2; exit 1; }
assert_file_contains "$SANDBOX/output.log" 'Password: unchanged (existing credential)'
assert_file_contains "$SANDBOX/output.log" 'set mqtt.1.topic.root meshcore/{IATA}/{PUBLIC_KEY}/packets'
assert_file_contains "$SANDBOX/output.log" 'The default root "meshcore" is denied'
assert_file_contains "$SANDBOX/docker.log" 'INSERT INTO core.owner_account_nodes'
assert_file_contains "$SANDBOX/docker.log" 'COMPOSE_BACKEND'
if grep -Fq 'CREDENTIAL_CREATE alice' "$SANDBOX/docker.log"; then
  printf 'link flow unexpectedly changed the existing credential\n' >&2
  exit 1
fi

# A second process adds a grant while discovery has released the lock. The
# discovery run must merge into the map it rereads after reacquiring the lock.
init_sandbox concurrent "alice=${NODE_A}"
PATH="$test_root/bin:$PATH" \
NEWUSER_REPO_DIR="$SANDBOX/repo" \
MESHCORE_INFRA_PROJECT_DIR="$SANDBOX/infra" \
TMPDIR="$SANDBOX" \
NEWUSER_DISCOVERY_POLL_SECONDS=0.05 \
FAKE_DOCKER_LOG="$SANDBOX/docker.log" \
FAKE_CREDENTIAL_FILE="$SANDBOX/credential-state" \
FAKE_DB_STATE_FILE="$SANDBOX/db-state" \
FAKE_EXISTING_USERS='alice,charlie' \
FAKE_EXISTING_DB_USERS=alice \
FAKE_DISCOVERY_WAIT_MARKER="$SANDBOX/discovery-waiting" \
FAKE_DISCOVERY_RELEASE="$SANDBOX/discovery-release" \
FAKE_DISCOVERY_NODE="$NODE_B" \
FAKE_DISCOVERY_USERNAME=charlie \
  bash "$SCRIPT_DIR/newuser.sh" --watch --timeout 10 --confirm-owner-grant "$NODE_B" charlie >"$SANDBOX/watcher.log" 2>&1 &
watcher_pid=$!
for _ in {1..100}; do
  [[ -e $SANDBOX/discovery-waiting ]] && break
  sleep 0.02
done
[[ -e $SANDBOX/discovery-waiting ]] \
  || { kill "$watcher_pid" 2>/dev/null || true; printf 'watcher did not enter discovery\n' >&2; exit 1; }
run_newuser "$SANDBOX" "$SANDBOX/second-run.log" 'alice,charlie' 'alice' '' --confirm-owner-grant "$NODE_C" bob "$NODE_C"
: >"$SANDBOX/discovery-release"
wait "$watcher_pid"
expected_map="OWNER_MQTT_USERNAME_MAP=alice=${NODE_A},bob=${NODE_C},charlie=${NODE_B}"
[[ $(<"$SANDBOX/repo/.env") == "$expected_map" ]] \
  || { printf 'concurrent owner map lost a grant: %s\n' "$(<"$SANDBOX/repo/.env")" >&2; exit 1; }

# Inject failures after each mutation class and check that EXIT rollback is
# idempotent and restores the mocked broker/config/database state.
for stage in credential environment db acl; do
  init_sandbox "rollback-${stage}" "alice=${NODE_A}"
  if run_newuser "$SANDBOX" "$SANDBOX/output.log" alice alice "$stage" --confirm-owner-grant "$NODE_B" dave "$NODE_B"; then
    printf 'expected injected %s failure\n' "$stage" >&2
    exit 1
  fi
  [[ $(<"$SANDBOX/repo/.env") == "OWNER_MQTT_USERNAME_MAP=alice=${NODE_A}" ]] \
    || { printf '%s failure did not restore the environment map\n' "$stage" >&2; exit 1; }
  [[ ! -e $SANDBOX/credential-state ]] \
    || { printf '%s failure left a broker credential behind\n' "$stage" >&2; exit 1; }
  [[ ! -e $SANDBOX/db-state ]] \
    || { printf '%s failure left owner database state behind\n' "$stage" >&2; exit 1; }
  if [[ $stage == credential ]]; then
    assert_file_contains "$SANDBOX/docker.log" 'CREDENTIAL_DELETE dave'
  fi
  if [[ $stage == db || $stage == acl ]]; then
    assert_file_contains "$SANDBOX/docker.log" 'DB_ROLLBACK dave'
  fi
  if [[ $stage == acl ]]; then
    compose_count="$(grep -c '^COMPOSE_BACKEND$' "$SANDBOX/docker.log")"
    [[ $compose_count -ge 2 ]] \
      || { printf 'ACL failure did not reapply restored backend config\n' >&2; exit 1; }
  fi
done

# Exercise the supplied baseline script in a fixture stack. Only Docker is fake.
init_owner_sandbox() {
  init_sandbox "$1" "alice=${NODE_A}"
  mkdir -p "$SANDBOX/repo"/{scripts,mosquitto,inventory}
  cp "$SCRIPT_DIR/refresh-owner-baseline.sh" "$SANDBOX/repo/scripts/"
  touch "$SANDBOX/repo"/{docker-compose.yml,docker-compose.live.yml}
  printf 'OWNER_AUTH_INVENTORY_BASELINE_PATH=/owner-auth-inventory/original.json\n' >>"$SANDBOX/repo/.env"
  if [[ -n ${fixture_dsn:-} ]]; then printf 'OWNER_DATABASE_URL=%s\n' "$fixture_dsn" >>"$SANDBOX/repo/.env"; fi
  cp "$SANDBOX/repo/.env" "$SANDBOX/original.env"
}

create_owner() {
  local fail_stage=$1
  shift
  run_newuser "$SANDBOX" "$SANDBOX/output.log" "${existing_credential-gallie}" "${existing_owner-}" "$fail_stage" \
    --create-owner "$@"
}

init_owner_sandbox promote
# This DSN uses a different database and sets an explicit libpq search_path.
# Match the backend's core-qualified SQL even if public contains shadow tables.
fixture_dsn='postgresql://role:fake%40phrase@fixture:5433/alternate?options=-c%20search_path%3Dpublic%2Ccore'
printf 'OWNER_DATABASE_URL=%s\n' "$fixture_dsn" >>"$SANDBOX/repo/.env"
export FAKE_EXPECTED_DSN='postgresql://role@fixture:5433/alternate?options=-c%20search_path%3Dpublic%2Ccore'
export FAKE_EXPECTED_PASSWORD='fake@phrase'
create_owner '' --confirm-owner-grant "$NODE_B" gallie "$NODE_B,${NODE_B,,}"
assert_file_contains "$SANDBOX/output.log" 'Password: unchanged (existing credential)'
grep -Fxq "OWNER_MQTT_USERNAME_MAP=alice=${NODE_A},gallie=${NODE_B}" "$SANDBOX/repo/.env"
grep -Fxq "gallie=${NODE_B}" "$SANDBOX/repo/grant"
# A retry must stop at the map precheck, without another configuration or grant write.
if create_owner '' --confirm-owner-grant "$NODE_B" gallie; then exit 1; fi
assert_file_contains "$SANDBOX/output.log" 'already exists in OWNER_MQTT_USERNAME_MAP'
expected_events="$(cat <<EOF
HTTP http://127.0.0.1:3000/readyz
ACCOUNT_CREATE gallie
COMPOSE_BACKEND
GRANT_WRITE gallie $NODE_B
HTTP http://127.0.0.1:3000/healthz
ACL_READBACK
BASELINE_EXPORT
BASELINE_VALIDATE
BASELINE_RECREATE
HTTP http://127.0.0.1:3000/readyz
EOF
)"
actual_events="$(grep -E '^(ACCOUNT_CREATE|COMPOSE_BACKEND|GRANT_WRITE|HTTP |ACL_READBACK|BASELINE_|DB_WRITE|CREDENTIAL_)' "$SANDBOX/docker.log")"
[[ $actual_events == "$expected_events" ]] || { echo "unexpected promotion events: $actual_events" >&2; exit 1; }
if grep -Eq 'fake(%40|@)phrase' "$SANDBOX/docker.log" "$SANDBOX/output.log"; then exit 1; fi

# Compose shell overrides win over the stack .env, including on rollback.
export OWNER_DATABASE_URL='postgresql://override@fixture/other'
export FAKE_EXPECTED_DSN=$OWNER_DATABASE_URL
unset FAKE_EXPECTED_PASSWORD
for stage in existing-db missing-passwd missing-confirmation mismatch missing-helper missing-baseline compose-preflight concurrent-insert unhealthy; do
  init_owner_sandbox "$stage"
  args=(--confirm-owner-grant "$NODE_B" gallie)
  case $stage in
    existing-db) existing_owner=gallie ;;
    missing-passwd) existing_credential='' ;;
    missing-confirmation) args=(gallie "$NODE_B") ;;
    mismatch) args+=("$NODE_C") ;;
    missing-helper) rm "$SANDBOX/repo/scripts/refresh-owner-baseline.sh" ;;
    missing-baseline) sed -i '/^OWNER_AUTH_INVENTORY_BASELINE_PATH=/d' "$SANDBOX/repo/.env" ;;
  esac
  cp "$SANDBOX/repo/.env" "$SANDBOX/original.env"
  if create_owner "$stage" "${args[@]}"; then echo "unexpected success: $stage" >&2; exit 1; fi
  if [[ $stage == existing-db ]]; then assert_file_contains "$SANDBOX/output.log" 'already exists in owner database'; fi
  cmp "$SANDBOX"/{original.env,repo/.env}
  if [[ $stage == concurrent-insert ]]; then
    grep -qx concurrent-owner "$SANDBOX/db-state"
  else
    [[ ! -e $SANDBOX/db-state ]]
  fi
  if grep -Eq '^(ACCOUNT_CREATE|DB_WRITE|DB_ROLLBACK|COMPOSE_BACKEND|CREDENTIAL_|GRANT_WRITE|BASELINE_)' "$SANDBOX/docker.log"; then
    echo "unexpected mutation: $stage" >&2; exit 1
  fi
  unset existing_owner existing_credential
done

init_owner_sandbox multiple-nodes
create_owner '' --confirm-owner-grant "$NODE_B" --confirm-owner-grant "$NODE_C" gallie
grep -Fxq "OWNER_MQTT_USERNAME_MAP=alice=$NODE_A,gallie=$NODE_B|$NODE_C" "$SANDBOX/repo/.env"
[[ $(grep -c '^GRANT_WRITE ' "$SANDBOX/docker.log") == 2 ]]

# A stack using the old implicit compose default must stop before any SQL.
init_owner_sandbox legacy-default
sed -i '/^OWNER_DATABASE_URL=/d' "$SANDBOX/repo/.env"
cp "$SANDBOX/repo/.env" "$SANDBOX/original.env"
if OWNER_DATABASE_URL='' FAKE_COMPOSE_DEFAULT='postgresql://fixture/legacy' create_owner '' --confirm-owner-grant "$NODE_B" gallie; then exit 1; fi
assert_file_contains "$SANDBOX/output.log" 'set OWNER_DATABASE_URL explicitly'
cmp "$SANDBOX"/{original.env,repo/.env}
if grep -q '^SQL' "$SANDBOX/docker.log"; then exit 1; fi

for stage in acl database-readback baseline-validate baseline-recreate final-health; do
  init_owner_sandbox "$stage"
  if create_owner "$stage" --confirm-owner-grant "$NODE_B" gallie; then echo "unexpected success: $stage" >&2; exit 1; fi
  cmp "$SANDBOX"/{original.env,repo/.env}
  [[ ! -e $SANDBOX/db-state && ! -e $SANDBOX/repo/grant && ! -e $SANDBOX/repo/acl ]]
  assert_file_contains "$SANDBOX/docker.log" 'DB_ROLLBACK gallie'
  if grep -Eq '^(CREDENTIAL_CREATE|CREDENTIAL_DELETE)' "$SANDBOX/docker.log"; then exit 1; fi
done

printf 'newuser confirmation, discovery, concurrency, create-owner, database routing, baseline and rollback tests passed\n'
