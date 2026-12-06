#!/usr/bin/env bash
# Drive two spiced processes against one Cayenne writer lease.
# Subcommands: seed | launch-pair | doctor | poll | run | cleanup | compare
set -euo pipefail

usage() {
  cat <<'EOF'
verify-cayenne-writer-identity.sh <seed|launch-pair|doctor|poll|run|cleanup|compare> [flags]

  seed         --work DIR [--backend file|s3]
  launch-pair  --spiced PATH --work DIR [--ids unset|distinct] [--stagger N]
  doctor       --work DIR [--spiced PATH]
  poll         --work DIR --evidence DIR --label LABEL [--seconds N] [--expect pass|fail]
  run          --spiced PATH --evidence DIR --label LABEL [--ids unset|distinct]
               [--backend file|s3] [--seconds N] [--stagger N] [--expect pass|fail]
  cleanup      --work DIR
  compare      --trunk-spiced PATH --branch-spiced PATH --evidence DIR [--seconds N]
EOF
}

die() { echo "error: $*" >&2; exit 1; }

# Exit codes beyond a plain failure: a trial whose observations are missing
# proves nothing either way, and a backend that cannot start is not a trial.
EXIT_INFRA=2
EXIT_BACKEND_UNAVAILABLE=3

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing command: $1"
}

WORK=""
SPICED=""
EVIDENCE=""
LABEL=""
SECONDS_N="75"
STAGGER_N="8"
IDS="unset"
BACKEND="file"
EXPECT="pass"
TRUNK_SPICED=""
BRANCH_SPICED=""
IDS_GIVEN=0
STAGGER_GIVEN=0
BACKEND_GIVEN=0
HOSTNAME_VALUE="verify-cayenne-writer-identity"
WRITER_LINE="Dataset 't' (cayenne) is now written by this instance"
DUPLICATE_NEEDLE="Another running instance uses SPICE_INSTANCE_ID"

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --work) WORK="$2"; shift 2 ;;
      --spiced) SPICED="$2"; shift 2 ;;
      --evidence) EVIDENCE="$2"; shift 2 ;;
      --label) LABEL="$2"; shift 2 ;;
      --seconds) SECONDS_N="$2"; shift 2 ;;
      --stagger) STAGGER_N="$2"; STAGGER_GIVEN=1; shift 2 ;;
      --ids) IDS="$2"; IDS_GIVEN=1; shift 2 ;;
      --backend) BACKEND="$2"; BACKEND_GIVEN=1; shift 2 ;;
      --expect) EXPECT="$2"; shift 2 ;;
      --trunk-spiced) TRUNK_SPICED="$2"; shift 2 ;;
      --branch-spiced) BRANCH_SPICED="$2"; shift 2 ;;
      --help|-h) usage; exit 0 ;;
      *) die "unknown flag: $1" ;;
    esac
  done
}

require_work() {
  [[ -n "$WORK" ]] || die "--work is required"
  mkdir -p "$WORK"
  WORK="$(cd "$WORK" && pwd)"
}

instance_dir() { echo "${WORK}/$1"; }
pidfile() { echo "$(instance_dir "$1")/spiced.pid"; }
logfile() { echo "$(instance_dir "$1")/spiced.log"; }
identityfile() { echo "$(instance_dir "$1")/spiced.identity"; }
binfile() { echo "$(instance_dir "$1")/spiced.binary"; }
httpfile() { echo "$(instance_dir "$1")/http.addr"; }

process_stat_field() {
  local pid="$1"
  local index="$2"
  python3 - "$pid" "$index" <<'PY'
import pathlib, sys
pid = sys.argv[1]
index = int(sys.argv[2])
try:
    text = pathlib.Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
except OSError:
    sys.exit(0)
parts = text.rsplit(")", 1)
if len(parts) != 2:
    sys.exit(0)
fields = parts[1].split()
if 0 <= index < len(fields):
    print(fields[index])
PY
}

process_exe() {
  readlink -f "/proc/$1/exe" 2>/dev/null || true
}

write_identity() {
  local inst="$1"
  local pid="$2"
  local exe starttime
  exe="$(process_exe "$pid")"
  starttime="$(process_stat_field "$pid" 19)"
  [[ -n "$exe" && -n "$starttime" ]] || die "could not record identity for ${inst} pid $pid"
  printf 'pid=%s\nexe=%s\nstarttime=%s\n' "$pid" "$exe" "$starttime" > "$(identityfile "$inst")"
}

identity_matches() {
  local inst="$1"
  local pid exe starttime got_exe got_start
  pid="$(cat "$(pidfile "$inst")" 2>/dev/null || true)"
  [[ -n "$pid" ]] || return 1
  exe="$(awk -F= '/^exe=/{print substr($0,5)}' "$(identityfile "$inst")" 2>/dev/null || true)"
  starttime="$(awk -F= '/^starttime=/{print $2}' "$(identityfile "$inst")" 2>/dev/null || true)"
  [[ -n "$exe" && -n "$starttime" ]] || return 1
  got_exe="$(process_exe "$pid")"
  got_start="$(process_stat_field "$pid" 19)"
  [[ "$got_exe" == "$exe" && "$got_start" == "$starttime" ]]
}

stop_pid_if_ours() {
  local pid="$1"
  [[ -n "$pid" ]] || return 0
  kill "$pid" 2>/dev/null || true
  local i
  for i in $(seq 1 20); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.25
  done
  if kill -0 "$pid" 2>/dev/null; then
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

resolve_spiced() {
  local path="$1"
  [[ -n "$path" && -x "$path" ]] || die "spiced is not executable: ${path:-<empty>}"
  local resolved
  resolved="$(readlink -f -- "$path" 2>/dev/null || true)"
  if [[ -z "$resolved" ]]; then
    if [[ "$path" == /* ]]; then
      resolved="$path"
    else
      resolved="$(cd "$(dirname -- "$path")" && pwd)/$(basename -- "$path")"
    fi
  fi
  [[ -x "$resolved" ]] || die "spiced is not executable: $resolved"
  printf '%s\n' "$resolved"
}

free_port() {
  python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

http_code() {
  curl -sS -o /dev/null -w '%{http_code}' --max-time 2 "$1" || echo "000"
}

wait_ready() {
  local addr="$1"
  local inst="$2"
  local url="http://${addr}/v1/ready"
  local deadline=$((SECONDS + 90))
  local last="unreachable"
  while (( SECONDS < deadline )); do
    local pid
    pid="$(cat "$(pidfile "$inst")" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
      die "instance ${inst} pid ${pid} exited before ready; see $(logfile "$inst")"
    fi
    local code body ready_body
    ready_body="$(instance_dir "$inst")/ready.body"
    : >"$ready_body"
    code="$(curl -sS -o "$ready_body" -w '%{http_code}' --max-time 2 "$url" 2>/dev/null || true)"
    body="$(tr -d '\r' <"$ready_body" 2>/dev/null || true)"
    last="${code:-000} ${body}"
    if [[ "$code" == "200" && "$body" == "ready" ]]; then
      echo "ready: ${inst} ${url}"
      return 0
    fi
    sleep 0.25
  done
  die "GET ${url} did not become 200 ready within 90s (last: ${last}); see $(logfile "$inst")"
}

minio_dir() { echo "${WORK}/minio"; }
minio_pidfile() { echo "$(minio_dir)/minio.pid"; }
minio_identity() { echo "$(minio_dir)/minio.identity"; }
minio_logfile() { echo "$(minio_dir)/minio.log"; }
minio_endpointfile() { echo "$(minio_dir)/endpoint"; }

start_minio() {
  command -v docker >/dev/null 2>&1 || {
    echo "minio: docker is not available" >&2
    return "$EXIT_BACKEND_UNAVAILABLE"
  }
  mkdir -p "$(minio_dir)"
  local cid
  cid="$(docker run -d --rm \
    -p 127.0.0.1::9000 \
    -e MINIO_ROOT_USER=minioadmin \
    -e MINIO_ROOT_PASSWORD=minioadmin \
    minio/minio:latest server /data --console-address :9001)" || {
    echo "minio: docker run minio failed" >&2
    return "$EXIT_BACKEND_UNAVAILABLE"
  }
  echo "$cid" > "$(minio_pidfile)"
  local hostport
  hostport="$(docker port "$cid" 9000/tcp | head -1 | awk -F: '{print $NF}')"
  [[ -n "$hostport" ]] || {
    echo "minio: published no port" >&2
    return "$EXIT_BACKEND_UNAVAILABLE"
  }
  local endpoint="http://127.0.0.1:${hostport}"
  printf '%s\n' "$endpoint" > "$(minio_endpointfile)"
  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    if curl -sS -o /dev/null --max-time 1 "$endpoint/minio/health/live"; then
      break
    fi
    sleep 0.25
  done
  python3 - "$endpoint" <<'PY' || die "could not create MinIO bucket"
import hashlib, hmac, sys, urllib.request
from datetime import datetime, timezone
endpoint = sys.argv[1].rstrip("/")
access, secret, bucket = "minioadmin", "minioadmin", "verify-bucket"
now = datetime.now(timezone.utc)
amz = now.strftime("%Y%m%dT%H%M%SZ")
datestamp = now.strftime("%Y%m%d")
region = "us-east-1"
payload_hash = hashlib.sha256(b"").hexdigest()
canonical = f"PUT\n/{bucket}\n\nhost:{endpoint[len('http://'):]}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_hash}"
scope = f"{datestamp}/{region}/s3/aws4_request"
sts = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
def sign(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()
k = sign(b"AWS4" + secret.encode(), datestamp)
k = sign(k, region)
k = sign(k, "s3")
k = sign(k, "aws4_request")
sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
auth = f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}"
req = urllib.request.Request(f"{endpoint}/{bucket}", method="PUT", headers={
    "x-amz-date": amz,
    "x-amz-content-sha256": payload_hash,
    "Authorization": auth,
    "Host": endpoint[len("http://"):],
})
urllib.request.urlopen(req, timeout=10).read()
print(f"created bucket {bucket} at {endpoint}")
PY
  echo "minio ${endpoint} cid=${cid}"
}

stop_minio() {
  [[ -f "$(minio_pidfile)" ]] || return 0
  local cid
  cid="$(cat "$(minio_pidfile)")"
  docker stop "$cid" >/dev/null 2>&1 || true
  rm -f "$(minio_pidfile)" "$(minio_endpointfile)"
}

write_spicepod() {
  local state_block="$1"
  mkdir -p "${WORK}/data" "${WORK}/state" "${WORK}/a" "${WORK}/b"
  cat > "${WORK}/data/t.csv" <<'CSV'
id,v
1,10
2,20
3,30
CSV
  local data
  data="$(cd "${WORK}/data" && pwd)"
  cat > "${WORK}/spicepod.yaml" <<YAML
version: v1
kind: Spicepod
name: verify-cayenne-writer-identity
runtime:
  params:
    cayenne_vnext: enabled
  state:
${state_block}
datasets:
  - from: file:${data}/t.csv
    name: t
    params:
      file_format: csv
    acceleration:
      enabled: true
      engine: cayenne
      mode: file
      refresh_mode: append
      refresh_check_interval: 5s
      primary_key: id
YAML
}

cmd_seed() {
  parse_args "$@"
  require_work
  case "$BACKEND" in
    file)
      mkdir -p "${WORK}/state"
      local state
      state="$(cd "${WORK}/state" && pwd)"
      write_spicepod "    location: file://${state}/"
      ;;
    s3)
      local minio_rc=0
      start_minio || minio_rc=$?
      (( minio_rc == 0 )) || return "$minio_rc"
      local endpoint
      endpoint="$(cat "$(minio_endpointfile)")"
      write_spicepod "    location: s3://verify-bucket/state/
    params:
      s3_endpoint: ${endpoint}
      s3_region: us-east-1
      s3_auth: key
      s3_key: minioadmin
      s3_secret: minioadmin
      allow_http: 'true'"
      ;;
    *) die "backend must be file or s3" ;;
  esac
  printf '%s\n' "$BACKEND" > "${WORK}/backend"
  echo "seeded ${WORK}/spicepod.yaml backend=${BACKEND}"
}

launch_one() {
  local inst="$1"
  local http="$2"
  local flight="$3"
  local metrics="$4"
  local id_value="$5"
  mkdir -p "$(instance_dir "$inst")"
  : > "$(logfile "$inst")"
  local pid
  cp "${WORK}/spicepod.yaml" "$(instance_dir "$inst")/spicepod.yaml"
  pid="$(
    cd "$(instance_dir "$inst")" || exit 1
    unset SPICE_INSTANCE_ID
    export HOSTNAME="${HOSTNAME_VALUE}"
    export SPICE_CONFIG_DIR="$(instance_dir "$inst")"
    if [[ -n "$id_value" ]]; then
      export SPICE_INSTANCE_ID="$id_value"
    fi
    nohup "$SPICED" --telemetry-enabled=false \
      --http "$http" --flight "$flight" --metrics "$metrics" \
      . >"$(logfile "$inst")" 2>&1 &
    echo $!
  )"
  echo "$pid" > "$(pidfile "$inst")"
  printf '%s\n' "$SPICED" > "$(binfile "$inst")"
  printf '%s\n' "$http" > "$(httpfile "$inst")"
  write_identity "$inst" "$pid"
  echo "started ${inst} pid=${pid} http=${http} id=${id_value:-unset}"
  wait_ready "$http" "$inst"
}

cmd_launch_pair() {
  parse_args "$@"
  [[ -n "$SPICED" ]] || die "launch-pair needs --spiced"
  require_work
  require_cmd curl
  SPICED="$(resolve_spiced "$SPICED")"
  [[ -f "${WORK}/spicepod.yaml" ]] || cmd_seed --work "$WORK" --backend "$BACKEND"
  local http_a flight_a metrics_a http_b flight_b metrics_b
  http_a="127.0.0.1:$(free_port)"
  flight_a="127.0.0.1:$(free_port)"
  metrics_a="127.0.0.1:$(free_port)"
  http_b="127.0.0.1:$(free_port)"
  flight_b="127.0.0.1:$(free_port)"
  metrics_b="127.0.0.1:$(free_port)"
  local id_a="" id_b=""
  case "$IDS" in
    unset) ;;
    distinct) id_a="writer-a"; id_b="writer-b" ;;
    *) die "--ids must be unset or distinct" ;;
  esac
  printf '%s\n' "$IDS" > "${WORK}/ids"
  printf '%s\n' "$STAGGER_N" > "${WORK}/stagger"
  launch_one a "$http_a" "$flight_a" "$metrics_a" "$id_a"
  sleep "$STAGGER_N"
  launch_one b "$http_b" "$flight_b" "$metrics_b" "$id_b"
}

sql_csv() {
  local addr="$1"
  local query="$2"
  curl -sS --max-time 10 -X POST "http://${addr}/v1/sql" \
    -H 'Content-Type: text/plain' -H 'Accept: text/csv' \
    --data "$query" || true
}

refresh_count() {
  local addr="$1"
  sql_csv "$addr" "SELECT count(*) AS n FROM runtime.task_history WHERE task = 'acceleration_refresh' AND \"input\" = 't'" \
    | awk -F, 'NR==2 { gsub(/\r/,""); print $1 }'
}

count_needle() {
  local file="$1"
  local needle="$2"
  local n
  n="$(grep -cF "$needle" "$file" 2>/dev/null || true)"
  echo "${n:-0}"
}

dataset_lease_files() {
  # Dataset leases live under .../datasets/.../leases/writer.json
  find "${WORK}/state" -path '*/datasets/*/leases/writer.json' -type f 2>/dev/null \
    || find "${WORK}" -path '*/datasets/*/leases/writer.json' -type f 2>/dev/null \
    || true
}

# Copies every dataset lease object from the MinIO bucket into ${WORK}/s3-leases,
# so the sampler reads the S3 backend's leases rather than local files.
fetch_s3_leases() {
  local endpoint dest listing key
  endpoint="$(cat "$(minio_endpointfile)" 2>/dev/null)" || return 0
  dest="${WORK}/s3-leases"
  rm -rf "$dest"
  mkdir -p "$dest"
  listing="$(curl -sS --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' --user minioadmin:minioadmin \
    "${endpoint}/verify-bucket?list-type=2&prefix=state/" 2>/dev/null || true)"
  while IFS= read -r key; do
    [[ -n "$key" ]] || continue
    mkdir -p "$dest/$(dirname "$key")"
    curl -sS --max-time 5 --aws-sigv4 'aws:amz:us-east-1:s3' --user minioadmin:minioadmin \
      -o "$dest/$key" "${endpoint}/verify-bucket/${key}" 2>/dev/null || rm -f "$dest/$key"
  done < <(printf '%s' "$listing" | grep -o '<Key>[^<]*/datasets/[^<]*/leases/writer\.json</Key>' \
    | sed -e 's/^<Key>//' -e 's/<\/Key>$//')
}

cmd_doctor() {
  parse_args "$@"
  require_work
  local inst
  for inst in a b; do
    identity_matches "$inst" || die "instance ${inst} identity mismatch"
    local addr
    addr="$(cat "$(httpfile "$inst")")"
    [[ "$(http_code "http://${addr}/health")" == "200" ]] || die "instance ${inst} /health is not 200"
    local body
    body="$(curl -sS --max-time 2 "http://${addr}/v1/ready" || true)"
    [[ "$body" == "ready" ]] || die "instance ${inst} /v1/ready is not ready"
    local datasets
    datasets="$(curl -sS --max-time 5 "http://${addr}/v1/datasets?status=true" || true)"
    echo "$datasets" | grep -q '"t"' || die "instance ${inst} does not list dataset t"
  done
  echo "doctor: a and b are the launched processes and serve t"
}

cmd_poll() {
  parse_args "$@"
  [[ -n "$EVIDENCE" && -n "$LABEL" ]] || die "poll needs --evidence and --label"
  require_work
  # Judge the pair as `seed` and `launch-pair` set it up, unless a flag says otherwise.
  if (( ! IDS_GIVEN )) && [[ -f "${WORK}/ids" ]]; then IDS="$(cat "${WORK}/ids")"; fi
  if (( ! STAGGER_GIVEN )) && [[ -f "${WORK}/stagger" ]]; then STAGGER_N="$(cat "${WORK}/stagger")"; fi
  if (( ! BACKEND_GIVEN )) && [[ -f "${WORK}/backend" ]]; then BACKEND="$(cat "${WORK}/backend")"; fi
  mkdir -p "$EVIDENCE/$LABEL"
  local dest
  dest="$(cd "$EVIDENCE/$LABEL" && pwd)"
  cp "${WORK}/spicepod.yaml" "$dest/spicepod.yaml"
  local sha version bin
  sha="$(git -C /workspace rev-parse HEAD 2>/dev/null || echo unknown)"
  version="unknown"
  bin="$(cat "$(binfile a)" 2>/dev/null || true)"
  if [[ -n "$bin" && -x "$bin" ]]; then
    version="$("$bin" --version 2>/dev/null | head -1 || true)"
    version="${version:-unknown}"
    if [[ "$version" =~ \(([0-9a-f]+)\) ]]; then
      sha="${BASH_REMATCH[1]}"
    fi
  fi
  local http_a http_b
  http_a="$(cat "$(httpfile a)")"
  http_b="$(cat "$(httpfile b)")"
  {
    echo "unix,path,generation,holder_identity,holder_process,lease_duration_ms"
  } > "$dest/leases.csv"
  local samples=0
  local deadline=$((SECONDS + SECONDS_N))
  while (( SECONDS < deadline )); do
    identity_matches a || die "instance a identity mismatch during poll"
    identity_matches b || die "instance b identity mismatch during poll"
    local ts
    ts="$(date +%s)"
    if [[ "$BACKEND" == "s3" ]]; then
      fetch_s3_leases
    fi
    python3 - "$ts" "$dest/leases.csv" "${WORK}" <<'PY'
import json, os, pathlib, sys
ts, dest, work = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
roots = [work / "state", work]
seen = set()
with dest.open("a", encoding="utf-8") as out:
    for root in roots:
        if not root.exists():
            continue
        for path in root.rglob("writer.json"):
            key = str(path.resolve())
            if key in seen:
                continue
            seen.add(key)
            try:
                rec = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            out.write("{},{},{},{},{},{}\n".format(
                ts,
                path.as_posix(),
                rec.get("generation", ""),
                rec.get("holder-identity") or rec.get("holder_identity", ""),
                rec.get("holder-process") or rec.get("holder_process", ""),
                rec.get("lease-duration-ms") or rec.get("lease_duration_ms", ""),
            ))
PY
    samples=$((samples + 1))
    sleep 2
  done

  cp "$(logfile a)" "$dest/a.spiced.log"
  cp "$(logfile b)" "$dest/b.spiced.log"
  local a_writer b_writer a_dup b_dup a_refresh b_refresh
  a_writer="$(count_needle "$dest/a.spiced.log" "$WRITER_LINE")"
  b_writer="$(count_needle "$dest/b.spiced.log" "$WRITER_LINE")"
  a_dup="$(count_needle "$dest/a.spiced.log" "$DUPLICATE_NEEDLE")"
  b_dup="$(count_needle "$dest/b.spiced.log" "$DUPLICATE_NEEDLE")"
  a_refresh="$(refresh_count "$http_a")"
  b_refresh="$(refresh_count "$http_b")"

  JUDGE_DEST="$dest" JUDGE_IDS="$IDS" JUDGE_A_WRITER="$a_writer" JUDGE_B_WRITER="$b_writer" \
    JUDGE_A_DUP="$a_dup" JUDGE_B_DUP="$b_dup" JUDGE_A_REFRESH="$a_refresh" JUDGE_B_REFRESH="$b_refresh" \
    JUDGE_SHA="$sha" JUDGE_VERSION="$version" JUDGE_SECONDS="$SECONDS_N" JUDGE_SAMPLES="$samples" \
    JUDGE_STAGGER="$STAGGER_N" JUDGE_BACKEND="$BACKEND" python3 - <<'PY' > "$dest/summary.txt"
import os, pathlib
dest = pathlib.Path(os.environ["JUDGE_DEST"])
ids = os.environ["JUDGE_IDS"]
a_writer = int(os.environ["JUDGE_A_WRITER"])
b_writer = int(os.environ["JUDGE_B_WRITER"])
a_dup = int(os.environ["JUDGE_A_DUP"])
b_dup = int(os.environ["JUDGE_B_DUP"])
a_refresh = os.environ["JUDGE_A_REFRESH"]
b_refresh = os.environ["JUDGE_B_REFRESH"]
sha = os.environ["JUDGE_SHA"]
version = os.environ["JUDGE_VERSION"]
seconds = os.environ["JUDGE_SECONDS"]
samples = os.environ["JUDGE_SAMPLES"]
stagger = os.environ["JUDGE_STAGGER"]
backend = os.environ["JUDGE_BACKEND"]
reasons = []
# A missing observation is not evidence of either outcome: it makes the trial
# an infrastructure error whatever --expect says.
infra = []
try:
    a_refresh_i, b_refresh_i = int(a_refresh), int(b_refresh)
except ValueError:
    a_refresh_i, b_refresh_i = -1, -1
    infra.append(f"refresh count unavailable or not a number, a={a_refresh!r} b={b_refresh!r}")

leases = []
rejected = 0
for line in (dest / "leases.csv").read_text(encoding="utf-8").splitlines()[1:]:
    parts = line.split(",", 5)
    if len(parts) < 6:
        continue
    path = parts[1]
    if "/datasets/" not in path:
        continue
    # A record with no valid generation, identity and process (for example
    # `{}`) names no owner, so it cannot show the writer is stable.
    if not parts[2].isdigit() or not parts[3].strip() or not parts[4].strip():
        rejected += 1
        continue
    leases.append(parts)

# Only these two modes have a judging branch; anything else would skip both
# and report success.
if ids not in ("unset", "distinct"):
    infra.append(f"unsupported --ids {ids!r}, expected 'unset' or 'distinct'")

# Every polling iteration must have observed a valid dataset lease: a failed
# fetch in a later poll could hide a writer change behind one early row.
observed = {row[0] for row in leases}
polls = int(samples)
if leases and len(observed) < polls:
    infra.append(f"only {len(observed)} of {polls} polls observed a valid dataset lease")

gens = {row[2] for row in leases}
holders = {row[4] for row in leases}
identities = {row[3] for row in leases}

writers_with_line = int(a_writer > 0) + int(b_writer > 0)
dups_with_line = int(a_dup > 0) + int(b_dup > 0)
refreshers = int(a_refresh_i > 0) + int(b_refresh_i > 0)
# The first holder of an empty location does not log "now written by this
# instance" (that line is a takeover). Dual-writer is both logs repeating it.
if ids == "unset":
    if writers_with_line > 1:
        reasons.append(f"both instances logged the writer line, a={a_writer} b={b_writer}")
    if refreshers != 1:
        reasons.append(f"expected exactly one instance to refresh t, a={a_refresh} b={b_refresh}")
    replica_dup = a_dup if a_refresh_i <= 0 else b_dup
    if replica_dup < 1:
        reasons.append(f"replica missing duplicate-identity error a_dup={a_dup} b_dup={b_dup}")
    writer_dup = a_dup if a_refresh_i > 0 else b_dup
    if writer_dup > 0:
        reasons.append("the writer logged a duplicate-identity error of itself")
    if not leases:
        infra.append(f"no valid dataset lease sample was collected from the {backend} backend ({rejected} without a valid generation, identity and process)")
    else:
        if len(gens) != 1:
            reasons.append(f"generation not stable: {sorted(gens)}")
        if len(holders) != 1:
            reasons.append(f"holder_process not stable: {sorted(holders)}")
elif ids == "distinct":
    if writers_with_line > 1:
        reasons.append(f"both instances logged the writer line, a={a_writer} b={b_writer}")
    if refreshers != 1:
        reasons.append(f"expected exactly one instance to refresh t, a={a_refresh} b={b_refresh}")
    replica_refresh = b_refresh_i if a_refresh_i > 0 else a_refresh_i
    writer_refresh = a_refresh_i if a_refresh_i > 0 else b_refresh_i
    if replica_refresh != 0:
        reasons.append(f"replica refresh count {replica_refresh} != 0")
    if writer_refresh < 1:
        reasons.append(f"writer refresh count {writer_refresh} < 1")
    if dups_with_line != 0:
        reasons.append(f"distinct ids must not log duplicate-identity a={a_dup} b={b_dup}")
    # A stable writer needs a lease to be stable: no sample is a missing
    # observation, not a pass.
    if not leases:
        infra.append(f"no valid dataset lease sample was collected from the {backend} backend ({rejected} without a valid generation, identity and process)")
    else:
        if len(gens) != 1:
            reasons.append(f"generation not stable: {sorted(gens)}")
        if len(holders) != 1:
            reasons.append(f"holder_process not stable: {sorted(holders)}")
result = "error" if infra else ("pass" if not reasons else "fail")
# What trunk's bug looks like: both processes act as the writer, so both
# refresh, or the lease changes hands (more than one generation or holder
# process). `--expect fail` accepts only this, not any failed check.
dual_writer = refreshers == 2 or len(gens) > 1 or len(holders) > 1
print(f"label={dest.name}")
print(f"git_head={sha}")
print(f"binary_version={version}")
print(f"ids={ids}")
print(f"backend={backend}")
print(f"stagger_s={stagger}")
print(f"seconds={seconds}")
print(f"samples={samples}")
print(f"a_writer_lines={a_writer}")
print(f"b_writer_lines={b_writer}")
print(f"a_duplicate_lines={a_dup}")
print(f"b_duplicate_lines={b_dup}")
print(f"a_refresh={a_refresh}")
print(f"b_refresh={b_refresh}")
print(f"dataset_generations={','.join(sorted(gens)) or 'none'}")
print(f"dataset_holder_processes={len(holders)}")
print(f"dataset_identities={','.join(sorted(identities)) or 'none'}")
print(f"rejected_lease_samples={rejected}")
print(f"dual_writer_signature={'yes' if dual_writer else 'no'}")
print(f"result={result}")
if infra:
    print("infrastructure errors:")
    for r in infra:
        print(f"  - {r}")
if reasons:
    print("reasons:")
    for r in reasons:
        print(f"  - {r}")
(dest / "judge.txt").write_text("\n".join([result] + infra + reasons) + "\n", encoding="utf-8")
PY
  cat "$dest/summary.txt"
  local got
  got="$(awk -F= '/^result=/{print $2}' "$dest/summary.txt")"
  if [[ "$got" == "error" ]]; then
    echo "error: observations missing, the trial proves nothing (${dest}/summary.txt)" >&2
    exit "$EXIT_INFRA"
  fi
  [[ "$got" == "$EXPECT" ]] || die "expected result=${EXPECT}, got result=${got} (${dest}/summary.txt)"
  if [[ "$EXPECT" == "fail" ]] && ! grep -qx 'dual_writer_signature=yes' "$dest/summary.txt"; then
    die "result=fail, but not the dual-writer regression: neither both processes refreshing nor more than one writer generation or holder process (${dest}/summary.txt)"
  fi
}

cmd_cleanup() {
  parse_args "$@"
  require_work
  local inst
  for inst in a b; do
    if [[ -f "$(pidfile "$inst")" ]]; then
      local pid
      pid="$(cat "$(pidfile "$inst")")"
      if identity_matches "$inst"; then
        stop_pid_if_ours "$pid"
      else
        echo "cleanup: identity mismatch; not signalling ${inst} pid $pid" >&2
      fi
    fi
    rm -f "$(pidfile "$inst")" "$(identityfile "$inst")" "$(binfile "$inst")"
  done
  stop_minio || true
}

CLEANUP_WORK=""

cleanup_side() {
  local dir="${CLEANUP_WORK:-}"
  [[ -n "$dir" ]] || return 0
  cmd_cleanup --work "$dir" || true
}

cmd_run() {
  parse_args "$@"
  [[ -n "$SPICED" && -n "$EVIDENCE" && -n "$LABEL" ]] || die "run needs --spiced --evidence --label"
  SPICED="$(resolve_spiced "$SPICED")"
  mkdir -p "$EVIDENCE"
  EVIDENCE="$(cd "$EVIDENCE" && pwd)"
  CLEANUP_WORK="$(mktemp -d "/tmp/spice-cayenne-writer-identity-${LABEL}-XXXX")"
  trap cleanup_side EXIT
  local seed_rc=0
  cmd_seed --work "$CLEANUP_WORK" --backend "$BACKEND" || seed_rc=$?
  if (( seed_rc != 0 )); then
    cleanup_side
    CLEANUP_WORK=""
    trap - EXIT
    return "$seed_rc"
  fi
  cmd_launch_pair --spiced "$SPICED" --work "$CLEANUP_WORK" --ids "$IDS" --stagger "$STAGGER_N"
  cmd_doctor --work "$CLEANUP_WORK" --spiced "$SPICED"
  cmd_poll --work "$CLEANUP_WORK" --evidence "$EVIDENCE" --label "$LABEL" --seconds "$SECONDS_N" \
    --ids "$IDS" --stagger "$STAGGER_N" --backend "$BACKEND" --expect "$EXPECT"
  cleanup_side
  CLEANUP_WORK=""
  trap - EXIT
}

run_one() {
  local spiced="$1"
  local label="$2"
  local ids="$3"
  local backend="$4"
  local stagger="$5"
  local expect="$6"
  echo "=== ${label} ids=${ids} backend=${backend} stagger=${stagger}s expect=${expect} ==="
  cmd_run --spiced "$spiced" --evidence "$EVIDENCE" --label "$label" \
    --ids "$ids" --backend "$backend" --seconds "$SECONDS_N" --stagger "$stagger" --expect "$expect"
}

cmd_compare() {
  parse_args "$@"
  [[ -n "$TRUNK_SPICED" && -n "$BRANCH_SPICED" && -n "$EVIDENCE" ]] || \
    die "compare needs --trunk-spiced --branch-spiced --evidence"
  TRUNK_SPICED="$(resolve_spiced "$TRUNK_SPICED")"
  BRANCH_SPICED="$(resolve_spiced "$BRANCH_SPICED")"
  mkdir -p "$EVIDENCE"
  EVIDENCE="$(cd "$EVIDENCE" && pwd)"
  local failed=0
  ( run_one "$TRUNK_SPICED" trunk-unset-1 unset file 8 fail ) || failed=1
  ( run_one "$TRUNK_SPICED" trunk-unset-2 unset file 8 fail ) || failed=1
  ( run_one "$TRUNK_SPICED" trunk-distinct distinct file 8 pass ) || failed=1
  ( run_one "$BRANCH_SPICED" branch-unset-1 unset file 8 pass ) || failed=1
  ( run_one "$BRANCH_SPICED" branch-unset-2 unset file 8 pass ) || failed=1
  ( run_one "$BRANCH_SPICED" branch-unset-stagger40 unset file 40 pass ) || failed=1
  ( run_one "$BRANCH_SPICED" branch-distinct distinct file 8 pass ) || failed=1
  # Each trial in a subshell: a `die` or its EXIT cleanup trap stays local to it.
  local s3_rc=0
  ( run_one "$BRANCH_SPICED" branch-unset-s3 unset s3 8 pass ) || s3_rc=$?
  case "$s3_rc" in
    0) echo "s3 trial: pass" ;;
    "$EXIT_BACKEND_UNAVAILABLE") echo "s3 trial: not run — the S3 backend (docker/MinIO) is unavailable" ;;
    *)
      echo "s3 trial: fail (exit ${s3_rc}) — see $EVIDENCE/branch-unset-s3"
      failed=1
      ;;
  esac
  echo "wrote evidence under $EVIDENCE"
  return "$failed"
}

main() {
  local cmd="${1:-}"
  shift || true
  case "$cmd" in
    seed) cmd_seed "$@" ;;
    launch-pair) cmd_launch_pair "$@" ;;
    doctor) cmd_doctor "$@" ;;
    poll) cmd_poll "$@" ;;
    run) cmd_run "$@" ;;
    cleanup) cmd_cleanup "$@" ;;
    compare) cmd_compare "$@" ;;
    ""|-h|--help) usage ;;
    *) die "unknown command: $cmd" ;;
  esac
}

# Sourced (by the helper's self-test), only the functions are defined.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
