"""Whole-VM resource sampling; cgroup working set and native PSS stay distinct."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import threading
import time

from common import MIN_FREE_BYTES, REPO, docker, safe_error, service_manifest, sql, utc_now, write_json
from context import phase_context
from docker_events import lifecycle_events
from fixtures import current_targets


MIB = 1024 * 1024


def nonnegative(value: str) -> int:
    if not re.fullmatch(r"0|[1-9][0-9]*", value):
        raise ValueError("cgroup counter must be a nonnegative integer")
    return int(value)


def container_cgroup(pid: int, *, proc_root: Path = Path('/proc'),
                     cgroup_root: Path = Path('/sys/fs/cgroup')) -> Path:
    if type(pid) is not int or pid <= 0:
        raise ValueError("running container PID is required")
    entries = [line.removeprefix('0::') for line in (proc_root / str(pid) / 'cgroup').read_text().splitlines()
               if line.startswith('0::')]
    if len(entries) != 1 or not entries[0].startswith('/'):
        raise RuntimeError("resource qualification requires one cgroup v2 membership")
    root = cgroup_root.resolve()
    group = (root / entries[0].lstrip('/')).resolve()
    if not group.is_relative_to(root):
        raise ValueError("container cgroup path is invalid")
    return group


def memory_limit_evidence(group: Path, host: dict) -> dict:
    """Kernel limits prove enforcement; Docker settings retain separate intent."""
    def limit(name):
        value = (group / name).read_text().strip()
        return 'max' if value == 'max' else nonnegative(value)

    memory, swap = host['Memory'], host['MemorySwap']
    if type(memory) is not int or memory < 0 or type(swap) is not int or swap < -1:
        raise ValueError("Docker memory settings are malformed")
    events = {}
    for line in (group / 'memory.swap.events').read_text().splitlines():
        fields = line.split()
        if len(fields) != 2 or fields[0] in events:
            raise ValueError("cgroup swap events are malformed")
        events[fields[0]] = nonnegative(fields[1])
    if not events:
        raise ValueError("cgroup swap events are missing")
    return {'memory_limit_bytes': memory, 'memory_swap_limit_bytes': swap,
            'effective_memory_max': limit('memory.max'), 'effective_swap_max': limit('memory.swap.max'),
            'swap_current_bytes': nonnegative((group / 'memory.swap.current').read_text().strip()),
            'swap_events': events}


def memory_limits_match(item: dict) -> bool:
    """The lean policy requests finite RAM and no additional container swap."""
    memory = item.get('memory_limit_bytes')
    events, current = item.get('swap_events'), item.get('swap_current_bytes')
    return type(memory) is int and memory > 0 \
        and type(item.get('memory_swap_limit_bytes')) is int and item['memory_swap_limit_bytes'] == memory \
        and type(item.get('effective_memory_max')) is int and item['effective_memory_max'] == memory \
        and type(item.get('effective_swap_max')) is int and item['effective_swap_max'] == 0 \
        and type(current) is int and current >= 0 and isinstance(events, dict) and bool(events) \
        and all(type(value) is int and value >= 0 for value in events.values())


def key_values(path: Path) -> dict[str, int]:
    result = {}
    for line in path.read_text().splitlines():
        parts = line.replace(":", "").split()
        if len(parts) >= 2 and parts[1].isdigit():
            result[parts[0]] = int(parts[1]) * (1024 if len(parts) > 2 and parts[2] == "kB" else 1)
    return result


def host_pressure(directory: Path = Path('/proc/pressure')) -> dict:
    pressure = {}
    for resource in ('io', 'memory'):
        try:
            lines = (directory / resource).read_text().splitlines()
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            if not fields or fields[0] not in ('some', 'full'):
                continue
            values = dict(field.split('=', 1) for field in fields[1:] if '=' in field)
            try:
                counters = {'avg10': float(values['avg10']), 'avg60': float(values['avg60']),
                            'avg300': float(values['avg300']), 'total_us': int(values['total'])}
            except (KeyError, ValueError):
                continue
            pressure.setdefault(resource, {})[fields[0]] = counters
    return pressure


def host_sample() -> dict:
    memory = key_values(Path("/proc/meminfo"))
    vm = key_values(Path("/proc/vmstat"))
    page_size = os.sysconf("SC_PAGE_SIZE")
    return {"at": utc_now(), "monotonic": time.monotonic(),
            "mem_total_bytes": memory["MemTotal"], "mem_available_bytes": memory["MemAvailable"],
            "swap_used_bytes": memory["SwapTotal"] - memory["SwapFree"],
            "swap_in_bytes_total": vm["pswpin"] * page_size,
            "swap_out_bytes_total": vm["pswpout"] * page_size,
            "disk_free_bytes": shutil.disk_usage(REPO).free,
            "disk_device": REPO.stat().st_dev,
            "load_average": list(os.getloadavg()), "pressure": host_pressure(),
            "cpu_ticks": [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]}


def native_pss(manifest: dict) -> dict:
    roots = set()
    for service in manifest["services"]:
        if service.get("kind") != "process" or not service.get("pid_file"):
            continue
        marker = (REPO / service["pid_file"]).resolve()
        if not marker.is_relative_to(REPO / "plans"):
            raise ValueError("native PID marker is outside owned plans directory")
        try:
            pid = int(marker.read_text().strip())
            expected = service.get("entrypoint")
            args = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
            if expected and expected not in args:
                raise ValueError(f"native PID ownership mismatch for {service['name']}")
            roots.add(pid)
        except (FileNotFoundError, ProcessLookupError):
            continue
    return process_memory(process_family(roots))


def process_family(roots: set[int], *, proc_root: Path = Path('/proc')) -> set[int]:
    if not roots:
        return set()
    parents = {}
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            status = key_values(entry / "status")
            parents[int(entry.name)] = status["PPid"]
        except (FileNotFoundError, ProcessLookupError, PermissionError, KeyError):
            continue
    selected = set(roots)
    while True:
        descendants = {pid for pid, parent in parents.items() if parent in selected}
        if descendants.issubset(selected):
            break
        selected.update(descendants)
    return selected


def process_memory(selected: set[int], *, proc_root: Path = Path('/proc'), best_effort: bool = False) -> dict:
    result, swapped, unreadable = {}, {}, 0
    for pid in selected:
        try:
            values = key_values(proc_root / str(pid) / 'smaps_rollup')
            result[str(pid)] = values["Pss"]
            swapped[str(pid)] = values.get("SwapPss")
        except (FileNotFoundError, ProcessLookupError):
            continue
        except (PermissionError, KeyError):
            if not best_effort:
                raise
            unreadable += 1
    return {"processes": result, "total_bytes": sum(result.values()),
            "swap_processes": swapped,
            "swap_total_bytes": sum(value for value in swapped.values() if value is not None),
            "swap_coverage_complete": unreadable == 0 and all(value is not None for value in swapped.values()),
            "unreadable_processes": unreadable}


def mixed_client_memory(harness, entrypoint, *, proc_root=Path('/proc')):
    """Match the measured Node process. Its three WebSockets share this one PID."""
    for pid in harness['processes']:
        try:
            argv = (proc_root / pid / 'cmdline').read_bytes().split(b'\0')
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        # The launcher passes Node options, then the absolute script path.
        script = next((arg for arg in argv[1:] if arg and not arg.startswith(b'-')), None)
        if Path(os.fsdecode(argv[0])).name == 'node' and script == os.fsencode(entrypoint):
            return {'pid': int(pid), 'pss_bytes': harness['processes'][pid],
                    'swap_pss_bytes': harness['swap_processes'][pid]}
    return None



def resource_probe(label, probe, *args):
    try:
        return probe(*args)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        # Commands and stderr can include database credentials or private data.
        raise RuntimeError(f"{label} failed ({safe_error(error)})") from None


CONTAINER_SAMPLE_TEMPLATE = (
    '{"Name":{{json .Name}},"Id":{{json .Id}},"RestartCount":{{json .RestartCount}},'
    '"State":{"Pid":{{json .State.Pid}},"OOMKilled":{{json .State.OOMKilled}},'
    '"StartedAt":{{json .State.StartedAt}},'
    '"Health":{{with index .State "Health"}}{"Status":{{json .Status}}}{{else}}{}{{end}}},'
    '"HostConfig":{"Memory":{{json .HostConfig.Memory}},"MemorySwap":{{json .HostConfig.MemorySwap}}},'
    '"CoreScopeData":['
    '{{if and (eq (index .Config.Labels "com.docker.compose.project") "ukmesh-companions") '
    '(eq (index .Config.Labels "com.docker.compose.service") "corescope")}}'
    '{{range .Mounts}}{{if eq .Destination "/data"}}{{json .Source}},{{end}}{{end}}{{end}}null]}'
)
CONTAINER_LIST_TEMPLATE = '{{.ID}}\t{{.Names}}\t{{.State}}\t{{.Status}}'
HEALTH_SUFFIX = re.compile(r' \((?:health: )?(healthy|unhealthy|starting|none)\)$')


def inspect_resident_containers(ids: list[str]) -> dict[str, dict]:
    inspected = resource_probe("Docker resident inspection", docker,
                               ["inspect", "--type", "container", "--format", CONTAINER_SAMPLE_TEMPLATE, *ids])
    metadata = [json.loads(line) for line in inspected.stdout.splitlines()]
    return {item['Id']: item for item in metadata}


def read_resident_cgroups(metadata) -> list[dict]:
    result = []
    for item in metadata:
        pid = item["State"]["Pid"]
        # A resident can exit between Docker's process list and cgroup reads.
        # Its absence remains visible to the required coverage and stability gates.
        if not pid:
            continue
        try:
            resident = running_container_sample(item, container_cgroup(pid))
            mounts = [Path(source) for source in item.get("CoreScopeData", []) if source is not None]
            if len(mounts) == 1 and mounts[0].resolve().is_relative_to(REPO / "plans"):
                resident["sqlite"] = sqlite_sizes(mounts[0])
            result.append(resident)
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


class ResidentContainerSampler:
    """Check current membership and health on every sample, with periodic inspection."""

    def __init__(self):
        self.metadata = {}

    def collect(self, *, refresh: bool) -> list[dict]:
        gathered = resource_probe("Docker resident listing", docker, ["ps", "--no-trunc", "--format",
            CONTAINER_LIST_TEMPLATE])
        live = {}
        for line in gathered.stdout.decode().splitlines():
            container_id, names, state, status = line.split('\t')
            if state == 'running':
                health = HEALTH_SUFFIX.search(status)
                live[container_id] = (names.split(','), health[1] if health else None)
        check = []
        for container_id, (names, health) in live.items():
            previous = self.metadata.get(container_id, {})
            if refresh or previous.get('Name', '').lstrip('/') not in names or (
                    health is None and previous.get('State', {}).get('Health')):
                check.append(container_id)
        if check:
            self.metadata.update(inspect_resident_containers(check))
        self.metadata = {container_id: self.metadata[container_id] for container_id in live}
        current = []
        for container_id, (_, health) in live.items():
            item = self.metadata[container_id]
            if health is not None and health != 'none':
                item = {**item, 'State': {**item['State'], 'Health': {'Status': health}}}
            current.append(item)
        return read_resident_cgroups(current)


def container_samples() -> list[dict]:
    return ResidentContainerSampler().collect(refresh=True)


def sqlite_sizes(directory: Path) -> dict:
    sizes = {}
    for label, filename in (("database_bytes", "analyzer.db"), ("wal_bytes", "analyzer.db-wal")):
        try:
            info = (directory / filename).stat()
            sizes[label] = info.st_size
            sizes[label.removesuffix("_bytes") + "_allocated_bytes"] = info.st_blocks * 512
        except FileNotFoundError:
            sizes[label] = 0
            sizes[label.removesuffix("_bytes") + "_allocated_bytes"] = 0
    return sizes


def running_container_sample(item: dict, group: Path) -> dict:
    current = int((group / "memory.current").read_text())
    stat = key_values(group / "memory.stat")
    events = key_values(group / "memory.events")
    io = {"rbytes": 0, "wbytes": 0, "rios": 0, "wios": 0}
    for line in (group / "io.stat").read_text().splitlines():
        for field in line.split()[1:]:
            key, value = field.split("=", 1)
            if key in io:
                io[key] += int(value)
    return {"name": item["Name"].lstrip("/"), "id": item["Id"],
            "current_bytes": current,
            "working_bytes": max(0, current - stat.get("inactive_file", 0)),
            "anon_bytes": stat.get("anon", 0), "file_bytes": stat.get("file", 0),
            "oom_kills": events.get("oom_kill", 0), "restarts": item["RestartCount"],
            "oom_killed": item["State"]["OOMKilled"],
            "started_at": item["State"]["StartedAt"],
            "health": item["State"].get("Health", {}).get("Status"),
            "cpu": key_values(group / "cpu.stat"), "io": io,
            **memory_limit_evidence(group, item["HostConfig"])}


def database_samples(targets: dict) -> list[dict]:
    records = []
    for label, container, user in (("ukmesh", "ukmesh-sample-db", "meshcore"),
                                    ("beacon", "ukmesh-companions-beacon-db-1", "beacon_dev")):
        value = resource_probe(f"{label} database counters", sql, container, targets[label], user, """SELECT json_build_object(
          'connections', (SELECT count(*) FROM pg_stat_activity),
          'max_connections', current_setting('max_connections')::integer,
          'active', (SELECT count(*) FROM pg_stat_activity WHERE state='active'),
          'waiting_locks', (SELECT count(*) FROM pg_locks WHERE NOT granted),
          'wait_classes', (SELECT coalesce(jsonb_object_agg(wait_event_type, sessions), '{}'::jsonb)
            FROM (SELECT wait_event_type, count(*) sessions FROM pg_stat_activity
                   WHERE datname = current_database() AND pid <> pg_backend_pid()
                     AND state IS DISTINCT FROM 'idle' AND wait_event_type IS NOT NULL
                   GROUP BY wait_event_type) waits),
          'deadlocks', (SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()),
          'database_bytes', pg_database_size(current_database()),
          'wal_file_bytes', (SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),
          'temp_file_bytes', (SELECT coalesce(sum(size),0) FROM pg_ls_tmpdir()),
          'temp_bytes', (SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()),
          'wal_bytes_position', pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0'),
          'checkpoints_timed', (SELECT checkpoints_timed FROM pg_stat_bgwriter),
          'checkpoints_requested', (SELECT checkpoints_req FROM pg_stat_bgwriter),
          'vacuum_count', (SELECT coalesce(sum(vacuum_count+autovacuum_count),0) FROM pg_stat_user_tables),
          'analyze_count', (SELECT coalesce(sum(analyze_count+autoanalyze_count),0) FROM pg_stat_user_tables),
          'fsync', current_setting('fsync'), 'synchronous_commit', current_setting('synchronous_commit'))""")
        records.append({"name": label, **json.loads(value)})
    return records


LOOKUP_COUNTERS = ('calls', 'total_exec_time', 'shared_blks_hit', 'shared_blks_read',
                   'temp_blks_read', 'temp_blks_written')


def lookup_query_counters(database: str) -> dict:
    """Observe only the selected fixture's application-role map, search and history SQL."""
    try:
        return json.loads(sql('ukmesh-sample-db', database, 'meshcore', """SELECT json_build_object(
          'stats_reset', info.stats_reset, 'deallocations', info.dealloc,
          'statements', (SELECT coalesce(jsonb_object_agg(queryid::text, jsonb_build_object(
            'shape', CASE WHEN query LIKE '/* ukmesh:node-history */ %' THEN 'node-history'
                          WHEN strpos(query, 'core.node_literal_search_text') > 0 THEN 'indexed-search'
                          WHEN strpos(query, 'STRPOS(LOWER(COALESCE(n.name') > 0 THEN 'short-search'
                          ELSE 'map-or-cursor' END,
            'calls', calls, 'total_exec_time', total_exec_time, 'shared_blks_hit', shared_blks_hit,
            'shared_blks_read', shared_blks_read, 'temp_blks_read', temp_blks_read,
            'temp_blks_written', temp_blks_written)), '{}'::jsonb)
          FROM pg_stat_statements
          WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
            AND userid = (SELECT oid FROM pg_roles WHERE rolname = 'meshcore_api')
            AND toplevel AND (query LIKE '/* ukmesh:node-map */ %'
                              OR query LIKE '/* ukmesh:node-history */ %')))
          FROM pg_stat_statements_info info""", timeout=5))
    except (subprocess.SubprocessError, ValueError, OSError) as error:
        return {'error': type(error).__name__}


def lookup_query_deltas(before: dict, after: dict) -> dict:
    if 'error' in before or 'error' in after:
        return {'before_error': before.get('error'), 'after_error': after.get('error')}
    if any(before[key] != after[key] for key in ('stats_reset', 'deallocations')):
        return {'error': 'PostgreSQL statement counters changed generation'}
    if not before['statements'].keys() <= after['statements'].keys():
        return {'error': 'a tracked PostgreSQL statement disappeared'}
    rows = {}
    for query_id, counters in after['statements'].items():
        prior = before['statements'].get(query_id, {})
        delta = {key: counters[key] - prior.get(key, 0) for key in LOOKUP_COUNTERS}
        if any(value < 0 for value in delta.values()):
            return {'error': 'PostgreSQL statement counters decreased'}
        if delta['calls']:
            rows[query_id] = {'shape': counters['shape'], **delta}
    return {'scope': 'selected database and HTTP role, including other sessions and native preparation',
            'statements': rows}


def evaluate(samples: list[dict], *, duration: float, warmup: float,
             required_containers: set[str] | None = None) -> dict:
    if not samples:
        return {"passed": False, "reason": "no resource samples"}
    start = samples[0]["host"]["monotonic"]
    steady = [row for row in samples if row["host"]["monotonic"] - start >= warmup]
    if len(steady) < 2:
        return {"passed": False, "reason": "at least two post-warmup samples are required"}
    headroom = sum(row["host"]["mem_available_bytes"] >= 384 * MIB for row in steady) / len(steady)
    memory_peak = max(row["runtime_working_bytes"] for row in samples)
    swap_growth = max(row["host"]["swap_used_bytes"] for row in steady) - steady[0]["host"]["swap_used_bytes"]
    excessive_seconds = 0.0
    sustained_swap = False
    for before, after in zip(steady, steady[1:]):
        elapsed = after["host"]["monotonic"] - before["host"]["monotonic"]
        movement = sum(after["host"][key] - before["host"][key]
                       for key in ("swap_in_bytes_total", "swap_out_bytes_total"))
        excessive_seconds = excessive_seconds + elapsed if elapsed > 0 and movement / elapsed > MIB else 0
        sustained_swap |= excessive_seconds >= 60
    first = {item["name"]: item for item in samples[0]["containers"]}
    required = required_containers if required_containers is not None else set(first)
    complete_coverage = bool(required) and all(required.issubset({item["name"] for item in row["containers"]}) for row in samples)
    healthy_coverage = all(item.get("health") in (None, "healthy") for row in samples
                           for item in row["containers"] if item["name"] in required)
    limit_mismatches = sorted({item['name'] for row in samples for item in row['containers']
                               if item['name'] in required and not memory_limits_match(item)})
    unstable = set()
    for row in samples:
        unstable.update(set(first) - {item["name"] for item in row["containers"]})
        for item in row["containers"]:
            prior = first.get(item["name"])
            if item["oom_killed"] or item["oom_kills"] > (prior or {}).get("oom_kills", 0):
                unstable.add(item["name"])
            if prior and (item["restarts"] > prior["restarts"] or item["id"] != prior["id"]
                          or item.get("started_at") != prior.get("started_at")):
                unstable.add(item["name"])
    actual_duration = samples[-1]["host"]["monotonic"] - start
    disk_min = min(row["host"]["disk_free_bytes"] for row in samples)
    database_rows = [item for row in samples for item in row.get("databases", [])]
    database_start = {}
    for item in database_rows:
        database_start.setdefault(item["name"], item)
    connection_reserve = bool(database_rows) and all(item["connections"] <= item["max_connections"] - 10 for item in database_rows)
    durable = bool(database_rows) and all(item["fsync"] == "on" and item["synchronous_commit"] == "on" for item in database_rows)
    deadlocks = any(item["deadlocks"] > database_start[item["name"]]["deadlocks"] for item in database_rows)
    checks = {"headroom": headroom >= .95, "runtime_memory": memory_peak <= 3072 * MIB,
              "swap_growth": swap_growth <= 128 * MIB, "swap_churn": not sustained_swap,
              "stable_containers": not unstable, "disk_headroom": disk_min >= MIN_FREE_BYTES,
              "complete_duration": actual_duration >= duration * .98,
              "complete_resident_coverage": complete_coverage,
              "healthy_resident_services": healthy_coverage,
              "effective_container_memory_limits": not limit_mismatches,
              "database_connection_reserve": connection_reserve,
              "database_durability": durable, "no_new_deadlocks": not deadlocks}
    return {"passed": all(checks.values()), "checks": checks, "sample_count": len(samples),
            "steady_samples": len(steady), "duration_seconds": actual_duration,
            "warmup_seconds": warmup, "headroom_fraction": headroom,
            "runtime_peak_bytes": memory_peak, "swap_growth_bytes": max(0, swap_growth),
            "disk_min_bytes": disk_min, "unstable_containers": sorted(unstable),
            "effective_limit_mismatches": limit_mismatches}


def sample(run: Path, *, seconds: int, interval: float, warmup: int,
           stop_event: threading.Event | None = None, ready_event: threading.Event | None = None,
           mixed_entrypoint: Path | None = None) -> dict:
    if not 1 <= seconds <= 86400 or not .5 <= interval <= 60 or warmup < 0 or warmup >= seconds:
        raise ValueError("sample requires 1..86400 seconds, .5..60 interval, and warmup shorter than duration")
    manifest = service_manifest()
    targets = current_targets()
    provenance = phase_context(run)
    output = run / "resources.jsonl"
    if output.exists():
        raise ValueError("resource samples already exist; use a fresh run directory")
    start = time.monotonic()
    next_database_sample = start
    next_harness_sample = start
    residents = ResidentContainerSampler()
    required = {service.get("container", service["name"]) for service in manifest["services"]
                if service.get("required", True) and service.get("kind", "container") == "container"}
    with lifecycle_events(run, required), output.open("x") as stream:
        output.chmod(0o600)
        while True:
            host = host_sample()
            database_due = time.monotonic() >= next_database_sample
            ending = stop_event.is_set() if stop_event else time.monotonic() - start >= seconds
            containers = residents.collect(refresh=database_due or ending)
            native = native_pss(manifest)
            row = {"host": host, "containers": containers, "native": native,
                   "runtime_working_bytes": sum(item["working_bytes"] for item in containers) + native["total_bytes"]}
            if time.monotonic() >= next_harness_sample:
                row["harness"] = process_memory(process_family({os.getpid()}), best_effort=True)
                if mixed_entrypoint:
                    row['mixed_client'] = mixed_client_memory(row['harness'], mixed_entrypoint)
                next_harness_sample = time.monotonic() + 10
            if database_due:
                row["databases"] = database_samples(targets)
                next_database_sample = time.monotonic() + 60
            stream.write(json.dumps(row) + "\n")
            stream.flush()
            if ready_event and not ready_event.is_set():
                ready_event.set()
            elapsed = time.monotonic() - start
            if (stop_event is None and elapsed >= seconds) or (stop_event and stop_event.is_set()):
                break
            if stop_event:
                stop_event.wait(interval)
            else:
                time.sleep(min(interval, seconds - elapsed))
    # The raw samples already live on disk. Decode them after load so the
    # collector's heap does not grow with every resident and every sample.
    with output.open() as stream:
        rows = [json.loads(line) for line in stream]
    result = evaluate(rows, duration=seconds, warmup=warmup, required_containers=required)
    events = []
    for line in (run / 'container-lifecycle.tsv').read_text().splitlines():
        timestamp, name, action, exit_code = line.split('\t')
        if name in required:
            events.append({'time_ns': int(timestamp), 'name': name, 'action': action,
                           'exit_code': int(exit_code) if exit_code.isdigit() else None})
    result['container_events'] = events
    result['checks']['stable_lifecycle'] = not events
    result['passed'] = all(result['checks'].values())
    harness = [row["harness"] for row in rows if "harness" in row]
    result["harness"] = {
        "samples": len(harness),
        "pss_peak_bytes": max((row["total_bytes"] for row in harness), default=0),
        "swap_pss_peak_bytes": max((row["swap_total_bytes"] for row in harness), default=0),
        "complete_swap_coverage": bool(harness) and all(row["swap_coverage_complete"] for row in harness),
    }
    if mixed_entrypoint:
        clients = [row['mixed_client'] for row in rows if row.get('mixed_client') is not None]
        swap = [row['swap_pss_bytes'] for row in clients if row['swap_pss_bytes'] is not None]
        result['mixed_client'] = {'scope': 'compiled Node process, three socket verifiers combined',
                                  'samples': len(clients), 'pss_peak_bytes': max((r['pss_bytes'] for r in clients), default=None),
                                  'swap_pss_peak_bytes': max(swap, default=None),
                                  'complete_swap_coverage': bool(clients) and len(swap) == len(clients)}
    result["required_containers"] = sorted(required)
    result["context"] = provenance
    write_json(run / "resources.json", result)
    return result
