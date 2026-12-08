"""Restore selected stores and retire only the copies recorded before provisioning."""
from pathlib import Path
import shutil
import tempfile

from common import docker, read_json, sql
from fixture_resume import prepare_applied_fixture
from fixture_session import restore, restore_lease, run_controller
from fixtures import FIXTURES, TOKEN, bundle, cluster_identity, fixture_database, selection_files
from target_safety import inspect_containers, publication_lease, read_intent, require_originals


def retire_clone(stage: dict) -> None:
    token = stage['clone']
    template = bundle(stage['template'])
    if not TOKEN.fullmatch(token) or token == template['token']:
        raise ValueError('rehearsal clone ownership differs')
    folder = FIXTURES / token
    if folder.resolve() != folder:
        raise ValueError('rehearsal clone path is not canonical')
    if folder.exists():
        manifest = read_json(folder / 'manifest.json')
        if manifest['token'] != token or manifest.get('cloned_from') != template['token']:
            raise ValueError('rehearsal clone manifest differs from its reservation')
    for item in inspect_containers().values():
        if any(Path(mount['Source']).resolve().is_relative_to(folder) for mount in item['Mounts']):
            raise ValueError('rehearsal clone is still mounted')
    eligible = []
    for store in template['databases']:
        container, user = store['container'], store['user']
        name = fixture_database(store['label'], template['kind'], token)
        if cluster_identity(container, user) != store['cluster']:
            raise ValueError('rehearsal clone cluster has changed')
        record = sql(container, 'postgres', user,
                     f"SELECT coalesce(shobj_description(oid,'pg_database'),'') || ':' || datallowconn"
                     f" FROM pg_database WHERE datname='{name}'")
        if not record:
            continue
        if record not in (f'ukmesh-owned-fixture:{token}:true', f'ukmesh-owned-fixture:{token}:false'):
            raise ValueError('rehearsal database has no matching ownership marker')
        active = f"SELECT count(*) FROM pg_stat_activity WHERE datname='{name}' AND backend_type<>'TimescaleDB Background Worker Scheduler'"
        if sql(container, 'postgres', user, active) != '0':
            raise ValueError('rehearsal database is still in use')
        eligible.append((container, user, name, active))
    for container, user, name, active in eligible:
        sql(container, 'postgres', user, f'ALTER DATABASE "{name}" ALLOW_CONNECTIONS false')
        if sql(container, 'postgres', user, active) != '0':
            raise ValueError('rehearsal database acquired a session while retiring')
        docker(['exec', container, 'dropdb', '--force', '-U', user, name], timeout=180)
        if sql(container, 'postgres', user, f"SELECT count(*) FROM pg_database WHERE datname='{name}'") != '0':
            raise ValueError('rehearsal database still exists after retirement')
    if folder.exists():
        shutil.rmtree(folder)


def cleanup(run: Path, planned: dict, *, verify_inventory: bool = True) -> None:
    with restore_lease():
        known = {planned['sample'], *[stage['clone'] for stage in planned['scales'] if stage.get('clone')]}
        selected = selection_files()['selection']
        intent = read_intent()
        pending = intent and intent['status'] == 'pending'
        if selected.get('targets') != 'original' or pending:
            if pending and intent['requested_selection'].get('targets') == 'original':
                token = intent['old_selection'].get('token')
            elif pending:
                token = intent['requested_selection'].get('token')
            else:
                token = selected.get('token')
            if token not in known:
                raise ValueError('the selected fixture does not belong to this rehearsal')
            attempt = Path(tempfile.mkdtemp(prefix='cleanup-', dir=run))
            if not pending:
                if prepare_applied_fixture(attempt) != token:
                    raise ValueError('fixture ownership changed while preparing recovery')
            restore(attempt, token)
        require_originals()
        with publication_lease():
            for stage in planned['scales']:
                if stage.get('clone'):
                    retire_clone(stage)
        require_originals()
        if verify_inventory:
            inventory = Path(tempfile.mkdtemp(prefix='restored-', dir=run))
            if run_controller('scripts/qualify-full-stack.sh', ['inventory', '--run', str(inventory)], {'signal': None}):
                raise RuntimeError('original service inventory is incomplete')
