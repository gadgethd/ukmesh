#!/usr/bin/env python3
"""Publish signed CMS sets, exercise remote recovery and rotate a dedicated mount or S3 prefix.

The signed receipt is the commit marker. A reader must authenticate it, then
check the entire ciphertext. Neither an object listing nor an ETag is evidence
of a successful transfer or a working restore.
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import weakref
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit


ID = re.compile(r'backup-(\d{8}T\d{6}Z)-[0-9a-f]{12,40}')
ARCHIVE = '.tar.gz.cms'
RECEIPT = '.receipt.json'
SIGNATURE = RECEIPT + '.sig'
MAGIC = b'MESHCORE-CMS-CHUNKS-v1\n'
LIMIT = 256 * 1024
DATASETS = {'analytics', 'owner_auth', 'mosquitto', 'redis', 'configuration',
            'infra_configuration', 'health_check'}
CHECKS = {'mqtt_round_trip', 'migrations', 'integrity', 'timescale_restore',
          'owner_lookup', 'owner_session_revocation', 'health_check', 'readiness'}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def instant(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    require(parsed.tzinfo is not None, 'missing UTC offset')
    return parsed.astimezone(timezone.utc)


def backup_date(identity):
    match = ID.fullmatch(identity)
    require(match, 'invalid backup name')
    return datetime.strptime(match[1], '%Y%m%dT%H%M%SZ').date()


def rotation(identities, verified):
    """Keep a single object set even if it wins all three periods."""
    keep = {verified}
    days, weeks, months = set(), set(), set()
    for name in sorted(identities, reverse=True):
        day = backup_date(name)
        for seen, period, limit in [(days, day, 7), (weeks, day.isocalendar()[:2], 4),
                                    (months, (day.year, day.month), 12)]:
            if len(seen) < limit and period not in seen:
                seen.add(period)
                keep.add(name)
    return sorted(set(identities) - keep)


def verify(data, signature, key):
    require(0 < len(data) <= LIMIT and 0 < len(signature) <= LIMIT, 'invalid receipt size')
    with tempfile.NamedTemporaryFile() as detached:
        detached.write(signature)
        detached.flush()
        subprocess.run(['openssl', 'dgst', '-sha256', '-verify', str(key), '-signature', detached.name],
                       input=data, stdout=subprocess.DEVNULL, check=True)
    result = json.loads(data)
    require(isinstance(result, dict), 'invalid signed receipt')
    return result


def validate(identity, data, signature):
    backup_date(identity)
    entry = verify(data, signature, os.environ['BACKUP_RECEIPT_VERIFY_KEY'])
    profile = os.environ.get('BACKUP_PROFILE', 'live')
    require(profile in ('ukmesh-dev', 'live')
            and ('ukmesh_dev' in entry.get('datasets', [])) == (profile == 'ukmesh-dev'),
            'signed backup profile differs from this destination')
    require(entry.get('format') == 'meshcore-backup-receipt-v1'
            and entry.get('status') == 'complete' and entry.get('backup_id') == identity
            and entry.get('archive') == identity + ARCHIVE
            and entry.get('encryption') == 'CMS-AES-256-CBC-CHUNKED-v1'
            and DATASETS.issubset(entry.get('datasets', []))
            and type(entry.get('archive_bytes')) is int and entry['archive_bytes'] > len(MAGIC)
            and re.fullmatch('[0-9a-f]{64}', entry.get('archive_sha256', ''))
            and re.fullmatch('[0-9a-f]{40}', entry.get('source_revision', '')),
            'incomplete or mismatched encrypted backup receipt')
    require(instant(entry['completed_at']) <= datetime.now(timezone.utc) + timedelta(minutes=5),
            'backup completion in the future')
    return entry


def stream_archive(stream, entry, destination=None):
    digest = hashlib.sha256()
    header = stream.read(len(MAGIC))
    require(header == MAGIC, 'archive is not a chunked CMS backup')
    total = 0
    block = header
    while block:
        total += len(block)
        require(total <= entry['archive_bytes'], 'excess archive data')
        digest.update(block)
        if destination:
            destination.write(block)
        block = stream.read(1024 * 1024)
    require(total == entry['archive_bytes'] and digest.hexdigest() == entry['archive_sha256'],
            'archive checksum or length mismatch')


class BackupStore:
    def receipt(self, identity):
        data, signature = self.small(identity, RECEIPT), self.small(identity, SIGNATURE)
        entry = validate(identity, data, signature)
        require(self.archive_size(identity) == entry['archive_bytes'], 'remote size mismatch')
        return entry, data, signature

    def publish(self, archive):
        require(archive.name.endswith(ARCHIVE), 'expected an encrypted archive')
        identity = archive.name.removesuffix(ARCHIVE)
        backup_date(identity)
        receipt, sig = (archive.with_name(identity + suffix) for suffix in (RECEIPT, SIGNATURE))
        for path in (archive, receipt, sig):
            require(path.is_file() and not path.is_symlink(), 'missing or unsafe backup file')
        require(max(receipt.stat().st_size, sig.stat().st_size) <= LIMIT, 'oversized receipt or signature')
        data, signature = receipt.read_bytes(), sig.read_bytes()
        entry = validate(identity, data, signature)
        with archive.open('rb') as source:
            stream_archive(source, entry)
        if identity not in self.list():
            self.upload(identity, archive)
            self.readback(entry)
            self.put(identity, SIGNATURE, signature)
            self.put(identity, RECEIPT, data)
        else:
            require(self.small(identity, RECEIPT) == data, 'refusing to replace a committed backup')
            self.readback(entry)
        require(self.receipt(identity)[1:] == (data, signature), 'published receipt did not round-trip')
        return identity

    def proof(self, now):
        directory = os.environ.get('RESTORE_RECEIPT_DIR')
        if not directory:
            return None
        path = Path(directory) / 'latest.json'
        if not path.exists():
            return None
        key = Path(os.environ['RESTORE_RECEIPT_VERIFY_KEY']).resolve(strict=True)
        require(not key.is_relative_to(path.parent.resolve()), 'restore trust key must be separate')
        der = subprocess.check_output(['openssl','pkey','-pubin','-in',str(key),'-outform','DER'])
        actual = hashlib.sha256(der).hexdigest()
        pin = os.environ['RESTORE_RECEIPT_VERIFY_KEY_SHA256'].lower().removeprefix('sha256:')
        require(actual == pin, 'restore verification key pin mismatch')
        proof = verify(path.read_bytes(), Path(str(path) + '.sig').read_bytes(), key)
        if proof.get('archive_origin') != self.origin:
            return None
        require(proof.get('format') == 'meshcore-restore-receipt-v1' and proof.get('status') == 'verified'
                and proof.get('verify_key_sha256') == 'sha256:' + pin
                and DATASETS.issubset(proof.get('datasets', []))
                and all(proof.get('checks', {}).get(k) == 'passed' for k in CHECKS),
                'invalid off-site restore evidence')
        finished = instant(proof['restore_verified_at'])
        started = instant(proof['restore_started_at'])
        completed = instant(proof['backup_completed_at'])
        require(completed <= started <= finished <= now + timedelta(minutes=5),
                'invalid recovery timestamps')
        if now - finished > timedelta(days=8) or started - completed > timedelta(hours=36):
            return None
        remote = self.receipt(proof['backup_id'])[0]
        require(proof['archive_sha256'] == remote['archive_sha256']
                and completed == instant(remote['completed_at'])
                and proof['source_revision'] == remote['source_revision'], 'different backup restored')
        return proof

    def local_limit(self, identity):
        now = datetime.now(timezone.utc)
        if not self.proof(now):
            return 3
        names = self.list()
        if not names or names[-1] != identity:
            return 3
        # Do not lose independent days of history during the first upload.
        days = set()
        for name in reversed(names):
            entry = self.receipt(name)[0]
            if name == identity and now - instant(entry['completed_at']) > timedelta(hours=36):
                return 3
            days.add(backup_date(name))
            if len(days) == 3:
                return 1
        return 3

    def download(self, identity, directory):
        entry, data, signature = self.receipt(identity)
        reserve = int(os.environ.get('MIN_FREE_GB', '10')) * 1024**3
        require(reserve > 0 and shutil.disk_usage(directory).free >= entry['archive_bytes'] + reserve,
                'insufficient space for remote download and restore')
        archive, receipt = directory / entry['archive'], directory / (identity + RECEIPT)
        with archive.open('xb') as output:
            self.readback(entry, output)
        receipt.write_bytes(data)
        (directory / (identity + SIGNATURE)).write_bytes(signature)
        return archive, receipt

    def drill(self):
        names = self.list()
        require(names, 'no completed backups at the configured destination')
        identity = names[-1]
        started = datetime.now(timezone.utc).replace(microsecond=0)
        with tempfile.TemporaryDirectory(prefix='ukmesh-remote-') as work:
            archive, receipt = self.download(identity, Path(work))
            env = dict(os.environ, RESTORE_ARCHIVE_ORIGIN=self.origin,
                       BACKUP_RECEIPT_SIGNATURE=str(receipt) + '.sig')
            subprocess.run([str(Path(__file__).with_name('restore-drill.sh')), str(archive), str(receipt)],
                           env=env, check=True)
        proof = self.proof(datetime.now(timezone.utc))
        require(proof and proof['backup_id'] == identity and instant(proof['restore_started_at']) >= started,
                'no fresh signed evidence for this remote drill')
        return identity

    def prune(self, apply):
        names = self.list()
        proof = self.proof(datetime.now(timezone.utc))
        require(proof and proof['backup_id'] in names, 'remote retention requires fresh restore evidence')
        for name in names:
            self.receipt(name)
        expired = rotation(names, proof['backup_id'])
        if apply and expired:
            # Re-read the newest ciphertext before expiring any older set.
            self.readback(self.receipt(names[-1])[0])
            for identity in expired:
                for suffix in (RECEIPT, SIGNATURE, ARCHIVE):
                    self.remove(identity, suffix)
        return expired


class MountedStore(BackupStore):
    """Dedicated, pre-mounted remote directory using only local filesystem APIs."""
    def __init__(self, directory, local):
        require(directory.is_absolute() and directory.resolve(strict=True) == directory,
                'the off-site directory must be an absolute path without symlinks')
        # Pin the directory descriptor for the operation. If the share goes
        # away, a subsequent open must never fall through to the host disk.
        self.fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        weakref.finalize(self, os.close, self.fd)
        require(os.fstat(self.fd).st_dev not in {local.stat().st_dev, Path(__file__).stat().st_dev},
                'off-site backups require a different filesystem from local backups and the checkout')
        marker = os.stat('.meshcore-offsite-target', dir_fd=self.fd, follow_symlinks=False)
        require(stat.S_ISREG(marker.st_mode), 'off-site marker must be a regular file')
        source = subprocess.check_output(['findmnt','-n','-T',str(directory),'-o','SOURCE,FSTYPE'])
        self.origin = 'mount:' + hashlib.sha256(source + os.fsencode(directory)).hexdigest()

    def list(self):
        return sorted(item.removesuffix(RECEIPT) for item in os.listdir(self.fd)
                      if item.endswith(RECEIPT) and ID.fullmatch(item.removesuffix(RECEIPT)))

    def read(self, identity, suffix):
        backup_date(identity)
        fd = os.open(identity + suffix, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.fd)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise ValueError('unexpected backup object type')
        return os.fdopen(fd, 'rb')

    def small(self, identity, suffix):
        with self.read(identity, suffix) as stream:
            data = stream.read(LIMIT + 1)
            require(0 < len(data) <= LIMIT, 'oversized receipt or signature')
            return data

    def archive_size(self, identity):
        with self.read(identity, ARCHIVE) as stream:
            return os.fstat(stream.fileno()).st_size

    def readback(self, entry, destination=None):
        with self.read(entry['backup_id'], ARCHIVE) as stream:
            stream_archive(stream, entry, destination)

    def create(self, name, write):
        # Exclusive creation even for incomplete sets. On retry a surviving
        # object must match in full before it can become part of a backup.
        try:
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=self.fd)
        except FileExistsError:
            return
        try:
            with os.fdopen(fd, 'wb') as output:
                write(output)
                output.flush()
                os.fsync(output.fileno())
            os.fsync(self.fd)
        except BaseException:
            os.unlink(name, dir_fd=self.fd)
            raise

    def upload(self, identity, archive):
        backup_date(identity)
        with archive.open('rb') as source:
            self.create(identity + ARCHIVE, lambda dest: shutil.copyfileobj(source, dest, 1024**2))

    def put(self, identity, suffix, data):
        backup_date(identity)
        self.create(identity + suffix, lambda dest: dest.write(data))
        require(self.small(identity, suffix) == data, 'refusing to replace an existing backup file')

    def remove(self, identity, suffix):
        backup_date(identity)
        os.unlink(identity + suffix, dir_fd=self.fd)
        os.fsync(self.fd)


class Store(BackupStore):
    def __init__(self, client, bucket, prefix):
        self.client = client
        endpoint = urlsplit(client.meta.endpoint_url)
        require(endpoint.scheme == 'https' and endpoint.hostname and not endpoint.username
                and not endpoint.password and not endpoint.query and not endpoint.fragment,
                'S3 must use a trusted HTTPS endpoint')
        require(re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket), 'invalid bucket')
        require(all(re.fullmatch('[A-Za-z0-9_-]+', part) for part in prefix.split('/')),
                'a dedicated non-empty S3 prefix is required')
        self.bucket, self.prefix = bucket, prefix + '/'
        # The successful drill must come from exactly this object store.
        self.origin = 's3:' + hashlib.sha256(
            (client.meta.endpoint_url + '\n' + bucket + '\n' + self.prefix).encode()).hexdigest()

    def key(self, identity, suffix):
        backup_date(identity)
        return {'Bucket': self.bucket, 'Key': self.prefix + identity + suffix}

    def list(self):
        sets = {}
        pages = self.client.get_paginator('list_objects_v2').paginate(Bucket=self.bucket, Prefix=self.prefix)
        for page in pages:
            for item in page.get('Contents', []):
                name = item['Key'].removeprefix(self.prefix)
                if name.endswith(RECEIPT) and ID.fullmatch(name.removesuffix(RECEIPT)):
                    sets[name.removesuffix(RECEIPT)] = item['Size']
        return sorted(sets)

    def small(self, identity, suffix):
        obj = self.client.get_object(**self.key(identity, suffix))
        with closing(obj['Body']) as stream:
            require(0 < obj['ContentLength'] <= LIMIT, 'oversized receipt or signature')
            data = stream.read(LIMIT + 1)
            require(len(data) == obj['ContentLength'], 'truncated receipt or signature')
            return data

    def archive_size(self, identity):
        return self.client.head_object(**self.key(identity, ARCHIVE))['ContentLength']

    def readback(self, entry, destination=None):
        obj = self.client.get_object(**self.key(entry['backup_id'], ARCHIVE))
        with closing(obj['Body']) as stream:
            stream_archive(stream, entry, destination)

    def upload(self, identity, archive):
        from boto3.s3.transfer import TransferConfig
        self.client.upload_file(str(archive), self.bucket, self.key(identity, ARCHIVE)['Key'],
                                Config=TransferConfig(max_concurrency=2, multipart_chunksize=16*1024*1024))

    def put(self, identity, suffix, data):
        self.client.put_object(**self.key(identity, suffix), Body=data)

    def remove(self, identity, suffix):
        self.client.delete_object(**self.key(identity, suffix))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest='command')
    commands.add_parser('publish').add_argument('archive', type=Path)
    commands.add_parser('drill')
    commands.add_parser('prune').add_argument('--apply', action='store_true')
    commands.add_parser('list')
    recover = commands.add_parser('recover')
    recover.add_argument('identity')
    recover.add_argument('directory', type=Path)
    args = parser.parse_args()
    mount, bucket = os.getenv('BACKUP_OFFSITE_DIR'), os.getenv('BACKUP_S3_BUCKET')
    require(bool(mount) != bool(bucket), 'configure exactly one off-site backup destination')
    if mount:
        store = MountedStore(Path(mount), Path(os.environ['BACKUP_OUTPUT_DIR']))
    else:
        import boto3
        from botocore.config import Config
        client = boto3.client('s3', endpoint_url=os.getenv('BACKUP_S3_ENDPOINT') or None,
                              config=Config(retries={'mode':'standard', 'max_attempts':4}))
        store = Store(client, bucket, os.environ['BACKUP_S3_PREFIX'])
    if args.command == 'publish':
        print(store.local_limit(store.publish(args.archive)))
    elif args.command == 'drill':
        print('Verified remote restore of', store.drill())
    elif args.command == 'prune':
        print(json.dumps({'apply':args.apply, 'expire':store.prune(args.apply)}))
    elif args.command == 'list':
        print(json.dumps(store.list()))
    else:
        backup_date(args.identity)
        args.directory.mkdir(mode=0o700, exist_ok=False)
        print(store.download(args.identity, args.directory)[0])


if __name__ == '__main__':
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        sys.exit('Off-site operation failed: ' + str(error))
