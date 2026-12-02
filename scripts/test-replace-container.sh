#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
replace_script="${script_dir}/replace-container.sh"
source_revision="0123456789abcdef0123456789abcdef01234567"
desired_image="registry.example/meshcore-backend@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
prior_image="registry.example/meshcore-backend@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

test -x "$replace_script"
for command in jq openssl sha256sum; do
  command -v "$command" >/dev/null
done

write_mock_commands() {
  local fake_bin="$1"

cat >"${fake_bin}/cosign" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$MOCK_COSIGN_LOG"
test "${1:-}" = "verify"
exit 0
EOF

  cat >"${fake_bin}/git" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case "${1:-} ${2:-}" in
  "rev-parse HEAD")
    printf '%s\n' "$MOCK_SOURCE_REVISION"
    ;;
  "diff --quiet"|"diff --cached")
    exit 0
    ;;
  *)
    printf 'unexpected git invocation: %s\n' "$*" >&2
    exit 90
    ;;
esac
EOF

  cat >"${fake_bin}/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '{"status":"ready"}\n'
EOF

  cat >"${fake_bin}/docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$MOCK_DOCKER_LOG"

command_name="${1:-}"
shift || true
case "$command_name" in
  compose)
    project_name=''
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --project-name)
          project_name="$2"
          shift 2
          ;;
        --project-directory|-f)
          shift 2
          ;;
        config)
          if [ "${2:-}" = "--services" ]; then
            printf '%s\n' backend mqtt-ingest db-migrate timescaledb app-ukmesh tagger-worker hopreach
            if [ "${MOCK_ADOPTION_MODE:-valid}" = long_service_list ]; then
              # More than a pipe buffer: an early grep -q exit must not turn
              # Compose's SIGPIPE into an incorrect unknown-service rejection.
              for ((index = 0; index < 10000; index++)); do printf 'fixture-service-%s\n' "$index"; done
            fi
          elif [ "${2:-}" != "-q" ]; then
            if [ "${2:-}" = "--format" ]; then
              printf '{"services":{}}\n'
            else
              printf 'services: {}\n'
            fi
          fi
          exit 0
          ;;
        ps)
          shift
          if [ "${1:-}" != "-q" ]; then
            printf 'unexpected compose ps invocation: %s\n' "$*" >&2
            exit 92
          fi
          service="${2:-}"
          if [ "$service" = "timescaledb" ] || [ "$project_name" = 'meshcore-infra' ]; then
            printf 'infra-timescaledb\n'
            exit 0
          fi
          mode=valid
          if [ "$service" = "$MOCK_ADOPTION_SERVICE" ]; then mode="$MOCK_ADOPTION_MODE"; fi
          case "$mode" in
            no_container) ;;
            multiple_containers) printf 'current-%s\nother-%s\n' "$service" "$service" ;;
            *) printf 'current-%s\n' "$service" ;;
          esac
          exit 0
          ;;
        run)
          if [[ ${*: -1} == dist/tools/prepareChartSnapshots.js ]]; then
            [[ "$*" == *"--no-deps -T backend node dist/tools/prepareChartSnapshots.js" ]] || exit 2
            [[ ${MOCK_CHART_PREP_FAIL:-false} != true ]] || exit 1
          else
            [[ ${*: -1} == db-migrate ]] || exit 1
          fi
          exit 0
          ;;
        exec)
          if [[ "$*" == *"timescaledb"* ]]; then
            printf '30\n'
          elif [[ "$*" == *"/readyz"* ]]; then
            if [[ ${MOCK_SMOKE:-} == readiness || ( ${MOCK_SMOKE:-} == candidate_readiness && $(cat "$MOCK_DOCKER_LOG.image") == "$MOCK_DESIRED_IMAGE" ) ]]; then
              printf '{"status":"degraded"}\n'
              exit 0
            fi
            printf '{"status":"ready"}\n'
          elif [[ "$*" == *"/metrics"* ]]; then
            printf 'meshcore_process_start_time_seconds 1\n'
          else
            printf 'unexpected docker compose exec invocation: %s\n' "$*" >&2
            exit 91
          fi
          exit 0
          ;;
        up)
          printf '%s\n' "${TAGGER_WORKER_IMAGE:-${BACKEND_IMAGE:-}}" >"$MOCK_DOCKER_LOG.image"
          if [ "${MOCK_FAIL_DESIRED_DEPLOY:-false}" = "true" ] \
            && [ "${BACKEND_IMAGE:-}" = "$MOCK_DESIRED_IMAGE" ]; then
            exit 1
          fi
          exit 0
          ;;
        *)
          printf 'unexpected docker compose invocation: %s\n' "$*" >&2
          exit 92
          ;;
      esac
    done
    ;;
  pull)
    if [[ -n ${MOCK_ARCHIVE_RECEIPT:-} && -f $MOCK_ARCHIVE_RECEIPT ]]; then
      mv -- "$MOCK_ARCHIVE_RECEIPT" "${MOCK_ARCHIVE_RECEIPT}.archived"
    fi
    ;;
  ps)
    # No name conflict in the absent-container drill.
    test "$MOCK_ADOPTION_MODE" = no_container
    ;;
  image)
    test "${1:-}" = "inspect"
    if [[ "$*" == *org.ukmesh.runtime-layout* ]]; then
      if [[ $MOCK_RELEASE_SERVICE == mqtt-ingest || ( $MOCK_CHANGE_RUNTIME_LAYOUT == true && $2 == "$MOCK_DESIRED_IMAGE" ) ]]; then
        printf 'split-v1\n'
      fi
    else
      printf '%s\n' "$MOCK_SOURCE_REVISION"
    fi
    ;;
  inspect)
    case "$*" in
      *'.Config.Image'*)
        printf '%s\n' "$MOCK_PRIOR_IMAGE"
        ;;
      *'.Config.Labels'*)
        service="${1#current-}"
        mode=valid
        if [ "$service" = "$MOCK_ADOPTION_SERVICE" ]; then mode="$MOCK_ADOPTION_MODE"; fi
        if [ "$mode" = malformed_labels ]; then printf 'invalid JSON\n'; exit 0; fi
        jq -n --arg directory "$MOCK_PROJECT_DIR" --arg mode "$mode" --arg service "$service" '
          {
            "com.docker.compose.project": "meshcore-analytics",
            "com.docker.compose.service": $service,
            "com.docker.compose.project.working_dir": $directory,
            "com.docker.compose.project.config_files": ($directory + "/docker-compose.yml")
          }
          | if $mode == "empty" then {}
            elif $mode == "missing_config" then .["com.docker.compose.project.config_files"] = ""
            elif $mode == "wrong_directory" then .["com.docker.compose.project.working_dir"] = "/wrong-source"
            elif $mode == "wrong_project" then .["com.docker.compose.project"] = "wrong-project"
            elif $mode == "wrong_service" then .["com.docker.compose.service"] = "wrong-service"
            elif $mode == "null_labels" then null
            elif $mode == "overlay_only" then .["com.docker.compose.project.config_files"] = ($directory + "/docker-compose.live.yml")
            elif $mode == "overlay" then .["com.docker.compose.project.config_files"] += ("," + $directory + "/docker-compose.live.yml")
            else . end'
        ;;
      *'.Config.Env'*)
        printf '%s\n' \
          'DATABASE_URL=postgresql://meshcore:fixture@timescaledb:5432/meshcore' \
          'REDIS_URL=redis://redis:6379'
        if [[ $MOCK_RELEASE_SERVICE == mqtt-ingest ]]; then printf 'UKMESH_RUNTIME_ROLE=api\n'; fi
        ;;
      *'.Config.User'*)
        printf '{"user":"1000:1000","groups":["1883","2000"]}\n'
        ;;
      *'.NetworkSettings.Networks'*)
        printf 'meshcore-net\n'
        ;;
      *'.State.Status'*)
        printf 'running\n'
        ;;
      *'.State.Running'*)
        printf 'true\n'
        ;;
      *'.State.Health'*)
        if [[ ${MOCK_SMOKE:-} == unhealthy && $(cat "$MOCK_DOCKER_LOG.image") == "$MOCK_DESIRED_IMAGE" ]]; then
          printf 'unhealthy\n'
        else
          printf 'healthy\n'
        fi
        ;;
      *)
        printf 'unexpected docker inspect invocation: %s\n' "$*" >&2
        exit 93
        ;;
    esac
    ;;
  run)
    # The live ACL fixture is readable only with its runtime identity/groups.
    # A compatibility container using just the image defaults would exit.
    [[ " $* " == *" --user 1000:1000 --group-add 1883 --group-add 2000 "* ]]
    printf 'compat-container-id\n'
    ;;
  exec)
    if [[ "$*" == *"infra-timescaledb"*"psql"* ]]; then
      printf '30\n'
      exit 0
    fi
    if [ "${MOCK_COMPAT_READY:-true}" != "true" ]; then
      exit 1
    fi
    if [[ "$*" == *"/readyz"* || "$*" == *"/api-readyz"* ]]; then
      printf '{"status":"ready"}\n'
    elif [[ "$*" == *"/api/stats"* ]]; then
      printf '{"totalNodes":1}\n'
    else
      printf 'unexpected docker exec invocation: %s\n' "$*" >&2
      exit 94
    fi
    ;;
  rm|logs)
    ;;
  *)
    printf 'unexpected docker invocation: %s\n' "$command_name $*" >&2
    exit 95
    ;;
esac
EOF

  chmod 0755 \
    "${fake_bin}/cosign" \
    "${fake_bin}/curl" \
    "${fake_bin}/docker" \
    "${fake_bin}/git"
}

run_case() {
  local case_name="$1"
  local compat_ready="$2"
  local fail_desired_deploy="$3"
  local expected_status="$4"
  local expected_up_count="$5"
  local signature_mode="$6"
  local adoption_mode="${7:-valid}"
  local service="${8:-backend}"
  local adoption_service="${9:-$service}"
  local test_root
  test_root="$(mktemp -d)"
  trap 'rm -rf -- "$test_root"' RETURN

  mkdir -p \
    "${test_root}/project/scripts/lib" \
    "${test_root}/infra" \
    "${test_root}/fake-bin" \
    "${test_root}/receipts" \
    "${test_root}/trust" \
    "${test_root}/releases"
  cp "$replace_script" "${test_root}/project/scripts/replace-container.sh"
  if [ -f "${script_dir}/check-compose-adoption.sh" ]; then
    cp "${script_dir}/check-compose-adoption.sh" "${test_root}/project/scripts/check-compose-adoption.sh"
  fi
  cp "${script_dir}/lib/restore-receipt-key.sh" "${test_root}/project/scripts/lib/"
  cp "${script_dir}/lib/infra-compose.sh" "${test_root}/project/scripts/lib/infra-compose.sh"
  chmod 0755 "${test_root}/project/scripts/replace-container.sh"
  printf 'services: {}\n' >"${test_root}/project/docker-compose.yml"
  printf 'services: {}\n' >"${test_root}/infra/docker-compose.yml"

  local now epoch backup_at drill_start
  epoch="$(date +%s)"
  now="$(date -u -d "@$epoch" +%Y-%m-%dT%H:%M:%SZ)"
  backup_at="$(date -u -d "@$((epoch - ${FIXTURE_RPO_SECONDS:-60}))" +%Y-%m-%dT%H:%M:%SZ)"
  drill_start="$(date -u -d "@$((epoch - ${FIXTURE_RTO_SECONDS:-30}))" +%Y-%m-%dT%H:%M:%SZ)"
  jq -n \
    --arg candidate "${FIXTURE_DRILL_REVISION:-$source_revision}" \
    --arg now "$now" --arg backup "$backup_at" --arg started "${FIXTURE_RESTORE_START:-$drill_start}" \
    '{
      format:"meshcore-restore-receipt-v1",
      receipt_id:"restore-fixture",
      application_source_revision:$candidate,
      status:"verified",
      backup_completed_at:$backup,
      restore_started_at:$started,
      restore_verified_at:$now,
      datasets:["analytics","owner_auth","mosquitto","redis","configuration","health_check"]
    }' >"${test_root}/receipts/restore-receipt.json"
  local verify_key="${test_root}/trust/receipt.pem" fingerprint
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "${test_root}/trust/sign.pem"
  openssl pkey -in "${test_root}/trust/sign.pem" -pubout -out "$verify_key"
  fingerprint="$(openssl pkey -pubin -in "$verify_key" -outform DER | sha256sum)"
  fingerprint="sha256:${fingerprint%% *}"
  openssl dgst -sha256 -sign "${test_root}/trust/sign.pem" -out "${test_root}/receipts/restore-receipt.json.sig" \
    "${test_root}/receipts/restore-receipt.json"
  case "$case_name" in
    missing_restore_key_pin) fingerprint="" ;;
    incorrect_restore_key_pin) fingerprint="$(printf '%064d' 0)" ;;
    colocated_restore_key)
      cp "$verify_key" "${test_root}/receipts/key.pem"
      ln -s "${test_root}/receipts/key.pem" "${test_root}/trust/link.pem"
      verify_key="${test_root}/trust/link.pem" ;;
  esac
  : >"${test_root}/cosign.pub"
  : >"${test_root}/cosign.log"
  : >"${test_root}/docker.log"
  write_mock_commands "${test_root}/fake-bin"

  local cosign_public_key="${test_root}/cosign.pub"
  local cosign_identity_regexp=""
  local cosign_oidc_issuer=""
  if [ "$signature_mode" = "keyless" ]; then
    cosign_public_key=""
    cosign_identity_regexp='^https://github.com/example/meshcore/.github/workflows/release.yml@'
    cosign_oidc_issuer='https://token.actions.githubusercontent.com'
  fi

  local archive_receipt=""
  if [[ $case_name == verified_receipt_survives_rotation ]]; then
    archive_receipt="${test_root}/receipts/restore-receipt.json"
  fi

  set +e
  PATH="${test_root}/fake-bin:${PATH}" \
    MOCK_SOURCE_REVISION="$source_revision" \
    MOCK_ARCHIVE_RECEIPT="$archive_receipt" \
    MOCK_PROJECT_DIR="${test_root}/project" \
    MOCK_ADOPTION_MODE="$adoption_mode" \
    MOCK_ADOPTION_SERVICE="$adoption_service" \
    MOCK_CHART_PREP_FAIL="${MOCK_CHART_PREP_FAIL:-false}" \
    MOCK_DESIRED_IMAGE="$desired_image" \
    MOCK_PRIOR_IMAGE="$prior_image" \
    MOCK_COMPAT_READY="$compat_ready" \
    MOCK_FAIL_DESIRED_DEPLOY="$fail_desired_deploy" \
    MOCK_RELEASE_SERVICE="$service" \
    MOCK_CHANGE_RUNTIME_LAYOUT="$([[ $expected_status == layout_rejected ]] && printf true || printf false)" \
    MOCK_DOCKER_LOG="${test_root}/docker.log" \
    MOCK_COSIGN_LOG="${test_root}/cosign.log" \
    COSIGN_PUBLIC_KEY="$cosign_public_key" \
    COSIGN_CERTIFICATE_IDENTITY_REGEXP="$cosign_identity_regexp" \
    COSIGN_CERTIFICATE_OIDC_ISSUER="$cosign_oidc_issuer" \
    RESTORE_RECEIPT_PATH="${test_root}/receipts/restore-receipt.json" \
    RESTORE_RECEIPT_VERIFY_KEY="$verify_key" \
    RESTORE_RECEIPT_VERIFY_KEY_SHA256="$fingerprint" \
    RELEASE_STATUS_DIR="${test_root}/releases" \
    MESHCORE_INFRA_PROJECT_DIR="${test_root}/infra" \
    COMPATIBILITY_TIMEOUT_SECONDS=1 \
    "${test_root}/project/scripts/replace-container.sh" \
      "$service" \
      "--image=${desired_image}" \
      "--backend-image=${desired_image}" \
      "--source-revision=${source_revision}" \
      >"${test_root}/stdout.log" 2>"${test_root}/stderr.log"
  local status=$?
  set -e

  if [[ $expected_status == key_rejected ]]; then
    test "$status" -eq 78
    grep -Eq 'RESTORE_RECEIPT_VERIFY_KEY(_SHA256)? must be|does not match RESTORE_RECEIPT_VERIFY_KEY_SHA256' "${test_root}/stderr.log"
    test ! -s "${test_root}/docker.log"
    test ! -s "${test_root}/cosign.log"
    printf '%s passed\n' "$case_name"
    return 0
  fi

  if [[ $expected_status == layout_rejected ]]; then
    test "$status" -eq 65
    grep -Fq 'Changing the MQTT runtime layout requires' "${test_root}/stderr.log"
    ! grep -Eq '^compose .* (up|run) ' "${test_root}/docker.log"
    printf '%s passed\n' "$case_name"
    return 0
  fi

  if [ "$expected_status" = "objective_rejected" ] || [ "$expected_status" = "timestamp_rejected" ]; then
    test "$status" -eq 65
    grep -Eq 'signed restore drill missed|signed restore evidence has missing or invalid' "${test_root}/stderr.log"
    if grep -Eq '^compose .* (up|run) ' "${test_root}/docker.log"; then return 1; fi
    printf '%s passed\n' "$case_name"
    return 0
  fi
  if [ -n "${FIXTURE_DRILL_REVISION:-}" ]; then
    test "$status" = 65
    grep -q 'did not verify the proposed application revision' "${test_root}/stderr.log"
    ! grep -Eq '^compose .* (up|run) ' "${test_root}/docker.log" || return 1
    printf '%s passed\n' "$case_name"
    return
  fi

  if [ "$adoption_mode" != "valid" ] && [ "$adoption_mode" != "overlay" ] && [ "$adoption_mode" != "long_service_list" ]; then
    if [ "$status" -ne 65 ]; then
      printf '%s: expected Compose adoption rejection (65), got %s\n' "$case_name" "$status" >&2
      return 1
    fi
    grep -q 'not Compose-adoptable' "${test_root}/stderr.log"
    grep -q "service ${adoption_service} is not Compose-adoptable" "${test_root}/stderr.log"
    grep -Fq 'up -d --no-deps --no-build' "${test_root}/stderr.log"
    grep -Fq 'check-compose-adoption.sh' "${test_root}/stderr.log"
    if [ "$adoption_mode" != no_container ]; then
      grep -Fq "docker rm -f -- current-${adoption_service}" "${test_root}/stderr.log"
    fi
    test ! -s "${test_root}/cosign.log"
    if grep -Eq '^(pull |compose .* (up|run) )' "${test_root}/docker.log"; then
      echo 'adoption guard allowed a mutation before rejection' >&2
      return 1
    fi
    test -z "$(find "${test_root}/releases" -type f -print -quit)"
    printf '%s passed\n' "$case_name"
    return 0
  fi
  if [[ $expected_status == deployed ]]; then
    test "$status" -eq 0
  elif [ "$status" -eq 0 ]; then
    printf '%s: expected a controlled failure\n' "$case_name" >&2
    return 1
  fi

  local release_status
  release_status="$(
    find "${test_root}/releases" -maxdepth 1 -type f -name '*.json' \
      -print -quit
  )"
  if [ -z "$release_status" ]; then
    printf '%s: expected a controlled release receipt, got exit %s\n' "$case_name" "$status" >&2
    cat "${test_root}/stderr.log" >&2
    return 1
  fi
  test "$(jq -r '.status' "$release_status")" = "$expected_status"
  if [[ -n $archive_receipt ]]; then
    test -f "${archive_receipt}.archived"
    test "$(jq -r '.restore_receipt_id' "$release_status")" = "restore-fixture"
  fi
  test "$(jq -r '.schema_version' "$release_status")" = "30"
  test "$(jq -r '.prior_image' "$release_status")" = "$prior_image"

  local up_count
  up_count="$(
    grep -Ec '^compose --project-name meshcore-analytics up ' \
      "${test_root}/docker.log" || true
  )"
  test "$up_count" -eq "$expected_up_count"
  if [ "$up_count" -gt 0 ]; then
    test "$(grep -Ec '^compose --project-name meshcore-analytics up .*--no-deps' "${test_root}/docker.log")" -eq "$up_count"
  fi
  if [[ $service == mqtt-ingest ]]; then
    grep -Eq '^exec .* /?.*127\.0\.0\.1:3000/api-readyz$' "${test_root}/docker.log"
    grep -Eq '^compose .* exec -T mqtt-ingest .*9091/metrics$' "${test_root}/docker.log"
    ! grep -Eq '^compose .* up .* backend$' "${test_root}/docker.log"
  fi
  if [[ $case_name == chart_preparation_stops_before_replacement ]]; then
    grep -qF 'backend node dist/tools/prepareChartSnapshots.js' "${test_root}/docker.log"
    ! grep -qF -- '--volumes-from current-backend:ro' "${test_root}/docker.log"
  else
    grep -Eq -- \
      '^run .* --volumes-from current-backend:ro( |$)' \
      "${test_root}/docker.log"
  fi
  if grep -qF 'ps -q timescaledb' "${test_root}/docker.log"; then
    local resolver_line migration_line
    resolver_line="$(grep -nF 'ps -q timescaledb' "${test_root}/docker.log" | head -1 | cut -d: -f1)"
    migration_line="$(grep -nF 'compose --project-name meshcore-analytics run --rm db-migrate' "${test_root}/docker.log" | head -1 | cut -d: -f1)"
    test -n "$migration_line"
    test "$resolver_line" -lt "$migration_line"
    grep -Fq 'exec -i infra-timescaledb psql -U meshcore -d meshcore -Atc' "${test_root}/docker.log"
  fi
  if [ "$signature_mode" = "keyless" ]; then
    grep -q -- '--certificate-identity-regexp' "${test_root}/cosign.log"
    grep -q -- '--certificate-oidc-issuer' "${test_root}/cosign.log"
    if grep -q -- '--key' "${test_root}/cosign.log"; then
      echo "keyless verification unexpectedly used a public key" >&2
      return 1
    fi
  else
    grep -q -- '--key' "${test_root}/cosign.log"
  fi
  printf '%s passed\n' "$case_name"
}

run_case \
  failed_deploy_rolls_back \
  true \
  true \
  rolled_back \
  2 \
  public-key
run_case failed_ingest_deploy_rolls_back_independently true true rolled_back 2 public-key valid mqtt-ingest
run_case runtime_layout_change_stops_before_migrations true false layout_rejected 0 public-key
run_case \
  incompatible_schema_stops_before_deploy \
  false \
  false \
  stopped \
  0 \
  keyless

for adoption_mode in empty missing_config wrong_directory wrong_project wrong_service no_container multiple_containers null_labels malformed_labels overlay_only; do
  run_case "adoption_${adoption_mode}_stops_before_mutation" true false stopped 0 public-key "$adoption_mode"
done

MOCK_CHART_PREP_FAIL=true run_case chart_preparation_stops_before_replacement true false stopped 0 keyless
run_case overlay_labels_remain_adoptable false false stopped 0 keyless overlay
run_case long_service_list_remains_adoptable false false stopped 0 keyless long_service_list
run_case invalid_frontend_stops_before_mutation true false stopped 0 public-key empty app-ukmesh
run_case valid_frontend_with_invalid_backend_stops_before_mutation true false stopped 0 public-key empty app-ukmesh backend

for service in tagger-worker hopreach; do
  run_case "${service}_supports_signed_release_preflight" false false stopped 0 keyless valid "$service"
done

MOCK_SMOKE=candidate_readiness run_case worker_failed_readiness true false rolled_back 2 public-key valid tagger-worker
MOCK_SMOKE=unhealthy run_case worker_unhealthy true false rolled_back 2 public-key valid tagger-worker
MOCK_SMOKE=readiness run_case worker_failed_rollback_probe true false rollback_failed 2 public-key valid tagger-worker
run_case worker_healthy true false deployed 1 public-key valid tagger-worker

printf 'replace-container rollback, compatibility and Compose adoption drills passed\n'
bash "${script_dir}/test-check-compose-adoption.sh"

FIXTURE_DRILL_REVISION=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa run_case different_drill_candidate true false stopped 0 public-key

FIXTURE_RPO_SECONDS=86400 FIXTURE_RTO_SECONDS=14400 run_case exact_recovery_objectives true false deployed 1 public-key
FIXTURE_RPO_SECONDS=86401 run_case missed_recovery_point true false objective_rejected 0 public-key
FIXTURE_RPO_SECONDS=86400 FIXTURE_RTO_SECONDS=14401 run_case missed_recovery_time true false objective_rejected 0 public-key
FIXTURE_RTO_SECONDS=61 run_case restore_before_backup true false objective_rejected 0 public-key
FIXTURE_RESTORE_START=now run_case relative_restore_start true false timestamp_rejected 0 public-key

for trust_case in missing_restore_key_pin incorrect_restore_key_pin colocated_restore_key; do
  run_case "$trust_case" true false key_rejected 0 public-key
done
run_case verified_receipt_survives_rotation true false deployed 1 public-key
