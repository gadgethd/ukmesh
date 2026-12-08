"""Run the production phases on sealed inputs with separately retryable cleanup."""
import fcntl
import os
from pathlib import Path
import shutil

from backups import ORIGINALS, SQLITE, backup_originals
from common import MIN_FREE_BYTES, REPO, STATE, command, digest, read_json, sql, utc_now, write_json
from fixture_session import qualify_batch, require_running
from fixtures import bundle, clone_bundle, prepare_lookup_fixture, stagger_fixture_maintenance
from owned_process import cancellation_scope
from rehearsal_cleanup import cleanup
from runtime_seal import seal_path, verify_run
from source_identity import expected_sources
from target_lease import child_context, target_lease
from target_safety import archive_replay_running, inspect_snapshot, publication_lease, require_originals

CLI = 'scripts/qualify-full-stack.sh'
CORE = 'scripts/full-dev/corescope-public.sh'
CHARTS = 'scripts/full-dev/prepare-chart-snapshots.sh'
PRODUCTION = ['--acceptance-profile', 'production']
WORK_RESERVE = 2 * 2**30


def receipt(run: Path) -> Path:
    return run / 'rehearsal.json'


def save(run: Path, state: dict) -> None:
    write_json(receipt(run), state)


def execute(run: Path, state: dict, cancellation: dict) -> None:
    # Validate all supplied templates before creating backups or changing stores.
    tokens = {'sample': state['sample'], **{item['scale']: item['template'] for item in state['scales']}}
    if len(set(tokens.values())) != 3:
        raise ValueError('select one distinct retained fixture per scale')
    with target_lease(exclusive=True), publication_lease():
        require_originals()
        if (STATE / 'runtime/replay/enabled.json').exists() or archive_replay_running(inspect_snapshot()):
            raise ValueError('stop local archive replay before the production rehearsal')
        for kind, token in tokens.items():
            if bundle(token)['kind'] != kind:
                raise ValueError(f'retained {kind} fixture has the wrong scale')
        verify_run(run, live=True)
        baseline = expected_sources()['baseline']['source_root']
        if not (run / 'backups.json').exists():
            sizes = [int(sql(container, 'postgres', user, f"SELECT pg_database_size('{database}')"))
                     for _, container, database, user in ORIGINALS]
            backup_reserve = sum(sizes) + max(sizes) + SQLITE.stat().st_size
            if shutil.disk_usage(REPO).free < MIN_FREE_BYTES + backup_reserve:
                raise ValueError('insufficient space for backup verification and the 10 GiB floor')
            if not backup_originals(run)['passed']:
                raise RuntimeError('backup verification failed')
        elif read_json(run / 'backups.json').get('passed') is not True:
            raise ValueError('the rehearsal requires four verified original-store backups')

    require_running(cancellation)
    sample = [(CLI, ['sample-maintenance']), (CLI, ['interfaces']), (CLI, ['native-tests']),
              (CORE, ['prepare']), (CORE, ['qualify-pg']), (CORE, ['qualify-ram']),
              ('scripts/dev-all.sh', ['start']), (CLI, ['core-projection'])]
    if qualify_batch(state['sample'], run, 'sample', sample, permit_sample=True):
        raise RuntimeError('sample qualification failed')

    reads = [(CLI, ['reads', '--paired', *PRODUCTION])]
    operations = [(CHARTS, []), (CLI, ['operations', '--paired'])]
    for stage in state['scales']:
        require_running(cancellation)

        def reserved(token):
            stage['clone'] = token
            save(run, state)

        clone = clone_bundle(stage['template'], on_reserved=reserved, reserve_bytes=WORK_RESERVE)
        if not stagger_fixture_maintenance()['passed']:
            raise RuntimeError('fixture maintenance scheduling failed')
        if not prepare_lookup_fixture(clone['token'])['passed']:
            raise RuntimeError('retained lookup fixture preparation failed')
        if stage['scale'] == '1x':
            steps = reads + operations + [(CLI, ['recovery'])]
        else:
            steps = [(CLI, ['soak', *PRODUCTION]),
                     (CLI, ['inventory']), (CLI, ['access']), (CLI, ['smoke'])] + reads + [
                         (CLI, ['parity', '--source-root', baseline])
                     ] + operations + [(CLI, ['report', *PRODUCTION])]
        if qualify_batch(clone['token'], run, stage['scale'], steps):
            raise RuntimeError(f"{stage['scale']} qualification failed")
        if stage['scale'] == '1x':
            cleanup(run, state, verify_inventory=False)
            stage['retired'] = True
            save(run, state)
    state['workload'] = 'passed'
    save(run, state)


def native_tests(run: Path) -> dict:
    from context import phase_context

    tested = [
        ('release-identity', ['node', 'scripts/check-release-identity.mjs']),
        ('release-components', ['bash', 'scripts/check-release-components.sh']),
        ('shared-contracts', ['node', 'scripts/generate-shared-contracts.mjs', '--check']),
        ('development-controller', ['python3', '-B', '-m', 'unittest', 'discover', '-s', 'scripts/full-dev', '-p', 'test_*.py']),
        ('qualification-controller', ['python3', '-B', '-m', 'unittest', 'discover', '-s',
                                      'scripts/full-dev/qualification', '-p', 'test_*.py']),
    ]
    before = phase_context(run)
    checks = []
    for name, argv in tested:
        fd = os.open(run / (name + '.private'), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'wb') as output:
            check = command(argv, timeout=900, check=False, output_stream=output, merge_stderr=True)
        checks.append({'name': name, 'passed': check.returncode == 0})
    checks.append({'name': 'native-runtime-stable', 'passed': phase_context(run) == before})
    result = {'passed': all(check['passed'] for check in checks), 'checks': checks, 'context': before}
    write_json(run / 'tests.json', result)
    return result


def verified_completed_report(run: Path) -> bool:
    """Recover the canonical verdict if the process stopped during restoration."""
    from report import REQUIRED

    path = run / 'report-production.json'
    if not path.is_file():
        return False
    report = read_json(path)
    seal = read_json(seal_path(run))
    expected = {
        'run_id': run.name, 'source': seal['source'], 'profile_sha256': seal['profile_sha256'],
    }
    phases = report.get('phases', [])
    if report.get('passed') is not True or report.get('context') != expected \
            or [item.get('phase') for item in phases] != list(REQUIRED):
        return False
    for item in phases:
        phase = item['phase']
        file = run / ('reads-native.json' if phase == 'reads' else phase + '.json')
        if not file.is_file() or item.get('passed') is not True or digest(file) != item.get('sha256'):
            return False
    return True


def run_rehearsal(run: Path, *, fixtures: tuple[str, str, str] | None = None) -> dict:
    if child_context()[1]:
        raise ValueError('start the rehearsal directly so it can own the target transition')
    path = run / '.rehearsal.lock'
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'r+') as lock, cancellation_scope('production rehearsal') as cancellation:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if fixtures is None:
            state = read_json(receipt(run))
        else:
            if receipt(run).exists():
                raise ValueError('a rehearsal already exists in this run')
            sample, one, ten = fixtures
            state = {'at': utc_now(), 'sample': sample, 'scales': [
                {'scale': '1x', 'template': one}, {'scale': '10x', 'template': ten},
            ], 'workload': 'pending', 'cleanup': 'pending'}
            save(run, state)
        try:
            if fixtures is not None:
                execute(run, state, cancellation)
        except BaseException:
            state['workload'] = 'failed'
            save(run, state)
            raise
        finally:
            try:
                if state['workload'] != 'passed' and verified_completed_report(run):
                    state['workload'] = 'passed'
                    save(run, state)
            finally:
                cleanup(run, state)
                state['cleanup'] = 'passed'
                save(run, state)
    result = {'passed': state['workload'] == state['cleanup'] == 'passed',
              'workload': state['workload'], 'cleanup': state['cleanup']}
    write_json(run / 'rehearsal-summary.json', result)
    return result
