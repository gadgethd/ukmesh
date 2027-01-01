"""Resolve every local memory boundary without deployment env or daemon access."""
from pathlib import Path
import json
import os
import subprocess
import unittest

ROOT=Path(__file__).resolve().parents[2]
MIB=1024**2


def compose(*files,**overrides):
    env={k:os.environ[k] for k in ('PATH','HOME') if k in os.environ}
    env.update({
        'POSTGRES_PASSWORD':'owned-fixture-only','MQTT_PASSWORD':'owned-fixture-only',
        'REDIS_PASSWORD':'owned-fixture-only','JWT_SECRET':'owned-fixture-secret-at-least-32-characters',
        'OPERATOR_SITE_TOKEN':'owned-fixture-only','ALERT_RECEIVER_TOKEN':'owned-fixture-only',
        'ANUBIS_ED25519_PRIVATE_KEY_HEX':'00'*64,'GRAFANA_ADMIN_PASSWORD':'owned-fixture-only',
        'HEALTHCHECK_SOURCE_REF':'0'*40,'CLOUDFLARE_TUNNEL_TOKEN':'',
        'BEACON_PUBLIC_READ_TOKEN':'owned-beacon-fixture-only',
        'BACKEND_IMAGE':'owned-backend:local','APP_IMAGE':'owned-app:local',
        'HEALTHCHECK_IMAGE':'owned-health:local','MOSQUITTO_RELOADER_IMAGE':'owned-reloader:local'})
    env.update(overrides)
    args=['docker','compose','--project-name','owned-memory-contract','--env-file','/dev/null','--profile','*']
    for name in files:args.extend(['-f',name])
    args.extend(['config','--format','json'])
    result=subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,check=True,timeout=30)
    return json.loads(result.stdout)['services']


class LocalMemoryPolicy(unittest.TestCase):
    def check_pairs(self,services,expected):
        self.assertEqual(set(services),set(expected))
        for name,size in expected.items():
            with self.subTest(name=name):
                self.assertEqual(int(services[name]['mem_limit']),size*MIB)
                self.assertEqual(int(services[name]['memswap_limit']),size*MIB)

    def test_sample_caps_unchanged_and_total_swap_equals_ram(self):
        self.check_pairs(compose('scripts/local-sample/compose.yml'),
                         {'db':2048,'redis':256,'mqtt-log-init':16,'mqtt':256})

    def test_sample_healthchecks_probe_startup_quickly_with_bounded_steady_failure_windows(self):
        services = compose('scripts/local-sample/compose.yml')
        for service, retries in (('db', 11), ('redis', 5), ('mqtt', 5)):
            with self.subTest(service=service):
                check = services[service]['healthcheck']
                self.assertEqual(check['test'][0], 'CMD')
                self.assertEqual(check['start_interval'], '2s')
                self.assertEqual(check['start_period'], '10s')
                self.assertEqual(check['interval'], '10s')
                self.assertEqual(check['timeout'], '3s')
                self.assertEqual(check['retries'], retries)

    def test_companion_healthchecks_use_bounded_cadence_and_corescope_readiness(self):
        services = compose('scripts/companion-dev/compose.yml')
        core = services['corescope']['healthcheck']
        self.assertEqual(core['test'], ['CMD', 'curl', '--fail', '--silent', 'http://127.0.0.1:3000/api/healthz'])
        for service, startup, retries in (('beacon-db','2s',11), ('beacon-redis','2s',5),
                                          ('corescope-ingestor','2s',11), ('corescope','3s',17),
                                          ('beacon','3s',17), ('beacon-web','5s',14)):
            with self.subTest(service=service):
                check = services[service]['healthcheck']
                self.assertEqual(check['start_interval'], startup)
                self.assertEqual(check['interval'], '10s')
                self.assertEqual(check['timeout'], '3s')
                self.assertEqual(check['retries'], retries)

    def test_dev_services_recover_and_initialisation_jobs_remain_one_shot(self):
        groups = [
            (('scripts/local-sample/compose.yml',), ('db', 'redis', 'mqtt'), ('mqtt-log-init',)),
            (('scripts/companion-dev/compose.yml',),
             ('beacon', 'beacon-db', 'beacon-redis', 'beacon-web', 'corescope', 'corescope-ingestor'),
             ('beacon-migrate', 'build', 'web-build')),
            (('scripts/full-dev/lan/compose.yml',), ('site', 'gateway'), ()),
            (('docker-compose.yml', 'scripts/full-dev/compose.yml'), ('external-test',), ('alert-bootstrap',)),
        ]
        for files, resident, one_shot in groups:
            services = compose(*files)
            for name in resident:
                self.assertEqual(services[name]['restart'], 'unless-stopped', name)
            for name in one_shot:
                self.assertEqual(services[name].get('restart', 'no'), 'no', name)

    def test_corescope_packet_store_fits_the_same_dev_and_production_budget(self):
        dev = compose('scripts/companion-dev/compose.yml')['corescope']
        live = compose('docker-compose.yml', 'docker-compose.live.yml', 'docker-compose.companions.yml',
                       CORESCOPE_RELEASE_IMAGE='fixture-core:local', CORESCOPE_ASSET_REVISION='fixture',
                       CORESCOPE_PUBLIC_CONFIG='/fixture/core.json', CORESCOPE_PUBLIC_DATA='/fixture/core',
                       BEACON_WEB_RELEASE_IMAGE='fixture-web:local', BEACON_SERVER_RELEASE_IMAGE='fixture-beacon:local',
                       BEACON_PUBLIC_SOURCE_DSN='fixture', BEACON_PUBLIC_PROJECTION_DSN='fixture',
                       BEACON_PUBLIC_PROJECTION_DATABASE='fixture', BEACON_PUBLIC_RETENTION_DAYS='30',
                       MQTT_RAM_PUBLIC_READ_TOKEN='fixture', BEACON_PUBLIC_READ_TOKEN='fixture')['corescope-public']
        for service, args in [(dev, dev['entrypoint']), (live, live['command'])]:
            self.assertEqual(args.count('-packet-store-max-mib'), 1)
            self.assertEqual(args[args.index('-packet-store-max-mib') + 1], '64')
            self.assertEqual(int(service['mem_limit']), 512 * MIB)
            self.assertEqual(int(service['memswap_limit']), 512 * MIB)
            self.assertEqual(service['environment']['GOMEMLIMIT'], '256MiB')

    def test_api_and_public_channel_worker_share_the_same_database_volume(self):
        services = compose('docker-compose.yml', 'scripts/full-dev/compose.yml')
        directory = '/var/lib/meshcore-spam-public-channels'
        for name in ('backend', 'spam-public-channel-worker'):
            service = services[name]
            self.assertEqual(service['environment']['SPAM_PUBLIC_CHANNEL_DB'], directory + '/public-channels.sqlite')
            mounts = [m for m in service['volumes'] if m['target'] == directory]
            self.assertEqual([m['source'] for m in mounts], ['spam_public_channel_data'])
            self.assertFalse(mounts[0].get('read_only', False))

    def test_sample_redis_has_a_stable_persistent_store(self):
        redis = compose('scripts/local-sample/compose.yml')['redis']
        self.assertEqual(redis['volumes'][0]['source'], 'sample-redis')
        self.assertEqual(redis['volumes'][0]['target'], '/data')
        options = dict(zip(redis['command'][1::2], redis['command'][2::2]))
        self.assertEqual(options['--appendonly'], 'yes')
        self.assertEqual(options['--appendfsync'], 'everysec')
        self.assertEqual(options['--maxmemory-policy'], 'noeviction')

    def test_dev_websocket_snapshot_concurrency_stays_below_the_http_pool(self):
        files = ('docker-compose.yml', 'scripts/full-dev/compose.yml')
        backend = compose(*files)['backend']['environment']
        self.assertEqual(backend['WS_INITIAL_STATE_CONCURRENCY'], '2')
        self.assertEqual(backend['DATABASE_POOL_MAX'], '8')
        self.assertEqual(compose(*files, WS_INITIAL_STATE_CONCURRENCY='3')['backend']['environment']
                         ['WS_INITIAL_STATE_CONCURRENCY'], '3')
        ci = compose('docker-compose.yml', 'docker-compose.ci.yml')['backend']['environment']
        self.assertEqual(ci['WS_INITIAL_STATE_CONCURRENCY'], '8')

    def postgres_settings(self, service):
        command = service['command']
        self.assertEqual(command[0], 'postgres')
        self.assertEqual(len(command) % 2, 1)
        settings = {}
        for index in range(1, len(command), 2):
            self.assertEqual(command[index], '-c')
            name, value = command[index + 1].split('=', 1)
            self.assertNotIn(name, settings)
            settings[name] = value
        return settings

    def test_postgres_policy_resolves_into_only_existing_database_with_original_bindings(self):
        services = compose('scripts/local-sample/compose.yml')
        self.assertEqual(set(services), {'db', 'redis', 'mqtt-log-init', 'mqtt'})
        database = services['db']
        self.assertEqual(self.postgres_settings(database), {
            'shared_preload_libraries': 'timescaledb,pg_stat_statements',
            'max_parallel_workers_per_gather': '0', 'max_connections': '100',
            'shared_buffers': '128MB', 'maintenance_work_mem': '64MB',
            'autovacuum_work_mem': '16MB', 'work_mem': '4MB', 'autovacuum_max_workers': '4',
            'max_worker_processes': '34', 'timescaledb.max_background_workers': '27', 'wal_compression': 'lz4',
        })
        self.assertEqual(database['image'], 'timescale/timescaledb@sha256:22e8a5ae7aef121d1537afe946dd7cc5deeeb63ab36ce19849d671bd3b663509')
        self.assertEqual(float(database['cpus']), 2.5)
        self.assertEqual(int(database['shm_size']), 1024 * MIB)
        self.assertEqual(database['container_name'], 'ukmesh-sample-db')
        self.assertEqual(database['environment'], {
            'POSTGRES_USER': 'meshcore', 'POSTGRES_PASSWORD': 'meshcore', 'POSTGRES_DB': 'meshcore',
        })
        self.assertEqual(len(database['ports']), 1)
        port = database['ports'][0]
        self.assertEqual((port['host_ip'], int(port['published']), int(port['target'])), ('127.0.0.1', 5433, 5432))
        volumes = {item['target']: item for item in database['volumes']}
        self.assertEqual(volumes['/var/lib/postgresql/data']['type'], 'volume')
        self.assertEqual(volumes['/var/lib/postgresql/data']['source'], 'sample-db')
        schema = volumes['/docker-entrypoint-initdb.d/010-base.sql']
        self.assertEqual(Path(schema['source']), ROOT / 'backend/src/db/schema/base.sql')
        self.assertTrue(schema['read_only'])
        self.assertEqual(database['healthcheck']['test'], ['CMD', 'pg_isready', '-h', '127.0.0.1', '-U', 'meshcore', '-d', 'meshcore'])

    def test_postgres_cpu_override_preserves_all_other_settings_and_services(self):
        files = ('scripts/local-sample/compose.yml',)
        before = compose(*files)
        after = compose(*files, POSTGRES_CPUS='3')
        self.assertEqual(float(after['db']['cpus']), 3)
        expected = dict(before)
        expected['db'] = dict(before['db'], cpus=after['db']['cpus'])
        self.assertEqual(after, expected)

    def test_postgres_overrides_change_only_declared_settings_without_changing_resources(self):
        before = compose('scripts/local-sample/compose.yml')
        after = compose('scripts/local-sample/compose.yml', POSTGRES_SHARED_BUFFERS='512MB',
                        POSTGRES_MAINTENANCE_WORK_MEM='128MB', POSTGRES_AUTOVACUUM_WORK_MEM='64MB',
                        POSTGRES_MAX_WORKER_PROCESSES='38', POSTGRES_TIMESCALE_BG_WORKERS='30',
                        POSTGRES_WAL_COMPRESSION='off')
        self.assertEqual(set(after), set(before))
        expected = self.postgres_settings(before['db'])
        expected.update(shared_buffers='512MB', maintenance_work_mem='128MB',
                        autovacuum_work_mem='64MB', max_worker_processes='38', wal_compression='off')
        expected['timescaledb.max_background_workers'] = '30'
        self.assertEqual(self.postgres_settings(after['db']), expected)
        for service in before:
            if service != 'db':
                self.assertEqual(after[service], before[service])
        expected_database = dict(before['db'])
        expected_database['command'] = after['db']['command']
        self.assertEqual(after['db'], expected_database)
        self.assertEqual(int(after['db']['mem_limit']), 2048 * MIB)
        self.assertEqual(int(after['db']['memswap_limit']), 2048 * MIB)

    def test_planner_estimates_are_only_analytics_services_and_preserve_resources(self):
        files = ('docker-compose.yml', 'scripts/full-dev/compose.yml')
        before = compose(*files)
        keys = ('DATABASE_ANALYTICS_RANDOM_PAGE_COST', 'DATABASE_ANALYTICS_EFFECTIVE_CACHE_SIZE')
        analytical = {'backend', 'region-snapshot-worker'}
        for service, value in before.items():
            if service in analytical:
                self.assertEqual({key: value['environment'][key] for key in keys},
                                 dict(zip(keys, ('4', '512MB'))))
            else:
                self.assertTrue(set(keys).isdisjoint(value.get('environment', {})), service)
        after = compose(*files, DATABASE_ANALYTICS_RANDOM_PAGE_COST='2.5',
                        DATABASE_ANALYTICS_EFFECTIVE_CACHE_SIZE='1GB')
        self.assertEqual(set(after), set(before))
        for service in before:
            expected = dict(before[service])
            if service in analytical:
                expected['environment'] = dict(expected['environment'], **dict(zip(keys, ('2.5', '1GB'))))
            self.assertEqual(after[service], expected)
        database = self.postgres_settings(compose('scripts/local-sample/compose.yml')['db'])
        self.assertNotIn('random_page_cost', database)
        self.assertNotIn('effective_cache_size', database)
        for service, value in before.items():
            if service == 'region-snapshot-worker':
                self.assertEqual(value['environment']['REGION_SCOPE_BITMAP_SCAN'], 'auto')
            else:
                self.assertNotIn('REGION_SCOPE_BITMAP_SCAN', value.get('environment', {}))
        regional = compose(*files, REGION_SCOPE_BITMAP_SCAN='1')
        for service in before:
            expected = dict(before[service])
            if service == 'region-snapshot-worker':
                expected['environment'] = dict(expected['environment'], REGION_SCOPE_BITMAP_SCAN='1')
            self.assertEqual(regional[service], expected)

    def test_public_runtime_cpu_weights_and_monitor_heap_budgets_resolve_in_each_profile(self):
        profiles = [
            ('docker-compose.yml', 'docker-compose.live.yml'),
            ('docker-compose.yml', 'scripts/full-dev/compose.yml'),
        ]
        for files in profiles:
            with self.subTest(files=files):
                before = compose(*files)
                self.assertEqual(int(before['backend']['cpu_shares']), 4096)
                self.assertEqual(int(before['mqtt-ingest']['cpu_shares']), 2048)
                self.assertEqual(before['loki']['environment']['GOMEMLIMIT'], '112MiB')
                prometheus = before['prometheus']['command']
                self.assertEqual(prometheus.count('--auto-gomemlimit.ratio=0.60'), 1)
                self.assertEqual(int(before['loki']['mem_limit']), 192 * MIB)
                self.assertEqual(int(before['prometheus']['mem_limit']), 320 * MIB)
                self.assertEqual(int(before['prometheus']['memswap_limit']), 320 * MIB)
                self.assertEqual(before['grafana']['environment']['GOMEMLIMIT'], '80MiB')
                self.assertEqual(int(before['grafana']['mem_limit']), 192 * MIB)
                self.assertEqual(int(before['grafana']['memswap_limit']), 192 * MIB)

                after = compose(*files, BACKEND_CPU_SHARES='3072', MQTT_INGEST_CPU_SHARES='1536',
                                LOKI_GOMEMLIMIT='140MiB', PROMETHEUS_GOMEMLIMIT_RATIO='0.85', PROMETHEUS_MEMORY_LIMIT='384m',
                                GRAFANA_GOMEMLIMIT='104MiB')
                expected = dict(before)
                expected['backend'] = dict(before['backend'], cpu_shares=3072)
                expected['mqtt-ingest'] = dict(before['mqtt-ingest'], cpu_shares=1536)
                expected['loki'] = dict(before['loki'], environment=dict(before['loki']['environment'],
                                                                        GOMEMLIMIT='140MiB'))
                expected['grafana'] = dict(before['grafana'], environment=dict(
                    before['grafana']['environment'], GOMEMLIMIT='104MiB',
                ))
                expected['prometheus'] = dict(before['prometheus'], command=[
                    '--auto-gomemlimit.ratio=0.85' if flag == '--auto-gomemlimit.ratio=0.60' else flag
                    for flag in prometheus
                ], mem_limit=str(384 * MIB), memswap_limit=str(384 * MIB))
                self.assertEqual(after, expected)

    def test_statistics_concurrency_default_and_override_preserve_the_complete_runtime(self):
        files = ('docker-compose.yml', 'scripts/full-dev/compose.yml')
        before = compose(*files)
        self.assertEqual(before['backend']['environment']['STATS_DB_QUERY_CONCURRENCY'], '1')
        after = compose(*files, STATS_DB_QUERY_CONCURRENCY='2')
        self.assertEqual(set(after), set(before))
        for service in before:
            expected = dict(before[service])
            if service == 'backend':
                expected['environment'] = dict(expected['environment'], STATS_DB_QUERY_CONCURRENCY='2')
            self.assertEqual(after[service], expected)

    def test_ci_retains_its_distinct_database_capacity_and_is_not_affected_by_policy_overrides(self):
        files = ('docker-compose.yml', 'docker-compose.ci.yml')
        before = compose(*files)['timescaledb']
        after = compose(*files, POSTGRES_CPUS='3', POSTGRES_SHARED_BUFFERS='512MB',
                        POSTGRES_MAINTENANCE_WORK_MEM='128MB', POSTGRES_AUTOVACUUM_WORK_MEM='64MB',
                        POSTGRES_WAL_COMPRESSION='off',
                        DATABASE_ANALYTICS_RANDOM_PAGE_COST='2.5', DATABASE_ANALYTICS_EFFECTIVE_CACHE_SIZE='1GB')['timescaledb']
        self.assertEqual(after, before)
        self.assertEqual(int(before['mem_limit']), 4096 * MIB)
        self.assertEqual(int(before['memswap_limit']), 4096 * MIB)
        self.assertEqual(int(before['shm_size']), 1024 * MIB)
        self.assertEqual(self.postgres_settings(before), {
            'max_connections': '300', 'max_worker_processes': '24', 'max_parallel_workers_per_gather': '0',
        })

    def test_all_companion_caps_include_build_and_migration_jobs(self):
        self.check_pairs(compose('scripts/companion-dev/compose.yml'),{
            'build':1200,'beacon-db':512,'beacon-redis':128,'corescope-ingestor':256,
            'corescope':512,'beacon-migrate':256,'beacon':384,'web-build':1200,'beacon-web':48})

    def test_full_overlay_helpers_and_all_required_main_caps_are_paired(self):
        services=compose('docker-compose.yml','scripts/full-dev/compose.yml')
        for name,service in services.items():
            self.assertGreater(int(service['mem_limit']),0,name)
            self.assertEqual(int(service['memswap_limit']),int(service['mem_limit']),name)
        for name in ('external-test','alert-bootstrap','mosquitto-reloader'):
            self.assertEqual(int(services[name]['mem_limit']),64*MIB)
        alloy=services['alloy']
        self.assertEqual(int(alloy['mem_limit']),128*MIB)
        self.assertEqual(alloy['environment']['GOMEMLIMIT'],'96MiB')
        self.assertEqual(alloy['command'],['run','--server.http.listen-addr=0.0.0.0:12345',
                                         '--storage.path=/var/lib/alloy/data','/etc/alloy/config.alloy'])
        mounts={m['target'] for m in alloy['volumes']}
        self.assertTrue({'/etc/alloy/config.alloy','/var/log/journal','/run/log/journal',
                         '/etc/machine-id','/var/lib/alloy'}.issubset(mounts))

    def test_larger_host_can_override_both_alloy_budgets_explicitly(self):
        services=compose('docker-compose.yml','scripts/full-dev/compose.yml',
                         ALLOY_MEMORY_LIMIT='256m',ALLOY_GOMEMLIMIT='192MiB')
        self.assertEqual(int(services['alloy']['mem_limit']),256*MIB)
        self.assertEqual(int(services['alloy']['memswap_limit']),256*MIB)
        self.assertEqual(services['alloy']['environment']['GOMEMLIMIT'],'192MiB')


if __name__=='__main__':unittest.main()
