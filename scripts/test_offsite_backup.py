"""Use the real SDK, real CMS and signed fixtures against loopback TLS only.

The full application drill is a separate operator test. Here its subprocess is
substituted with a decrypt-and-compare fixture confined to a temporary folder.
"""
import hashlib
import json
import os
import ssl
import subprocess
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape

import offsite_backup as storage


class Objects(BaseHTTPRequestHandler):
    """The small subset of S3 used by the rotation job, including multipart."""
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass

    def handle_request(self):
        self.assert_signed()
        url = urlsplit(self.path)
        params = parse_qs(url.query, keep_blank_values=True)
        key = url.path.removeprefix('/ukmesh-test/').lstrip('/')
        files = self.server.files
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        status = 200
        if self.command == 'PUT':
            if 'partNumber' in params:
                self.server.parts[int(params['partNumber'][0])] = body
            else:
                files[key] = body
            body = b''
        elif self.command == 'POST' and 'uploads' in params:
            self.server.parts = {}
            body = b'<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>'
        elif self.command == 'POST':
            files[key] = b''.join(chunk for _,chunk in sorted(self.server.parts.items()))
            self.server.multipart = True
            body = b'<CompleteMultipartUploadResult><ETag>ok</ETag></CompleteMultipartUploadResult>'
        elif self.command == 'DELETE':
            files.pop(key, None)
            status = 204
        elif 'list-type' in params:
            contents = ''.join(f'<Contents><Key>{escape(name)}</Key><Size>{len(value)}</Size></Contents>'
                               for name, value in files.items() if name.startswith(params['prefix'][0]))
            body = f'<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>'.encode()
        elif key in files:
            body = files[key]
        else:
            status = 404
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('ETag','"test"')
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def assert_signed(self):
        if not self.headers.get('Authorization','').startswith('AWS4-HMAC-SHA256 '):
            raise AssertionError('unsigned object operation')

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = handle_request


class Offsite(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.key, self.cert, self.pub = (self.root / name for name in ['key.pem','cert.pem','pub.pem'])
        subprocess.run(['openssl','req','-x509','-nodes','-newkey','rsa:2048','-days','1','-subj',
                        '/CN=localhost','-addext','subjectAltName=IP:127.0.0.1','-keyout',self.key,
                        '-out',self.cert], check=True, stderr=subprocess.DEVNULL)
        subprocess.run(['openssl','pkey','-in',self.key,'-pubout','-out',self.pub], check=True)
        der = subprocess.check_output(['openssl','pkey','-pubin','-in',self.pub,'-outform','DER'])
        self.pin = hashlib.sha256(der).hexdigest()
        self.proof = self.root / 'proof' / 'latest.json'
        self.proof.parent.mkdir()
        env = patch.dict(os.environ, {'MIN_FREE_GB':'1', 'NO_PROXY':'127.0.0.1','BACKUP_PROFILE':'live',
          'BACKUP_RECEIPT_VERIFY_KEY': str(self.pub), 'RESTORE_RECEIPT_DIR':str(self.proof.parent),
          'RESTORE_RECEIPT_VERIFY_KEY':str(self.pub), 'RESTORE_RECEIPT_VERIFY_KEY_SHA256':self.pin})
        env.start()
        self.addCleanup(env.stop)
        self.now = datetime.now(timezone.utc).replace(microsecond=0)

    def start_object_store(self):
        # Keep filesystem and rotation tests usable on a NAS-only installation.
        try:
            import boto3
            from botocore.config import Config
        except ModuleNotFoundError as exc:
            if exc.name != 'boto3':
                raise
            self.skipTest('the loopback S3 tests require boto3')
        self.server = ThreadingHTTPServer(('127.0.0.1',0), Objects)
        self.server.files = {}
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(self.cert,self.key)
        self.server.socket = ctx.wrap_socket(self.server.socket,server_side=True)
        threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval':0.05},daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        client = boto3.client('s3', endpoint_url='https://127.0.0.1:'+str(self.server.server_port),
            verify=str(self.cert), region_name='eu-west-2', aws_access_key_id='fixture',aws_secret_access_key='fixture',
            config=Config(connect_timeout=4,read_timeout=8,signature_version='s3v4',s3={'addressing_style':'path'},retries={'max_attempts':0}))
        self.store = storage.Store(client, 'ukmesh-test', 'test/snapshots')

    def sign(self, path, value):
        path.write_text(json.dumps(value))
        subprocess.run(['openssl','dgst','-sha256','-sign',self.key,'-out',str(path)+'.sig',path],check=True)

    def fixture(self, age=0, size=512):
        when = self.now - timedelta(days=age)
        name = 'backup-' + when.strftime('%Y%m%dT%H%M%SZ') + '-' + 'a'*12
        self.contents = os.urandom(size)
        part = subprocess.check_output(['openssl','cms','-encrypt','-binary','-aes-256-cbc','-outform','DER',
                                        self.cert],input=self.contents)
        data = storage.MAGIC + f'{len(part):020d}\n'.encode() + part + b'0'*20 + b'\n'
        archive = self.root / (name + storage.ARCHIVE)
        archive.write_bytes(data)
        self.entry = {'format':'meshcore-backup-receipt-v1','backup_id':name,
          'archive':archive.name, 'status':'complete','datasets':list(storage.DATASETS),
          'source_revision':'a'*40,'archive_bytes':len(data),'archive_sha256':hashlib.sha256(data).hexdigest(),
          'encryption':'CMS-AES-256-CBC-CHUNKED-v1','completed_at':when.isoformat()}
        self.sign(self.root / (name+storage.RECEIPT), self.entry)
        return archive

    def restore(self, args, **kwargs):
        if not str(args[0]).endswith('/restore-drill.sh'):
            return self.run_command(args, **kwargs)
        data = Path(args[1]).read_bytes()[len(storage.MAGIC):]
        size = int(data[:20])
        decoded = subprocess.check_output(['openssl','cms','-decrypt','-binary','-inform','DER',
            '-recip',self.cert,'-inkey',self.key], input=data[21:21+size])
        self.assertEqual(decoded,self.contents)
        self.assertEqual(json.loads(Path(args[2]).read_text()), self.entry)
        self.assertEqual(kwargs['env']['BACKUP_RECEIPT_SIGNATURE'], args[2]+'.sig')
        when = datetime.now(timezone.utc).isoformat()
        proof = {**self.entry,'format':'meshcore-restore-receipt-v1','status':'verified',
            'verify_key_sha256':'sha256:'+self.pin,'backup_completed_at':self.entry['completed_at'],
            'restore_started_at':when,'restore_verified_at':when,'checks':dict.fromkeys(storage.CHECKS,'passed'),
            'archive_origin':kwargs['env']['RESTORE_ARCHIVE_ORIGIN']}
        self.sign(self.proof,proof)

    def test_profiles_cannot_share_recovery_evidence(self):
        self.start_object_store()
        archive = self.fixture()
        with patch.dict(os.environ, BACKUP_PROFILE='ukmesh-dev'):
            with self.assertRaisesRegex(ValueError, 'profile'):
                self.store.publish(archive)
            self.assertFalse(self.server.files)
            self.entry['datasets'].append('ukmesh_dev')
            self.sign(self.root / (self.entry['backup_id'] + storage.RECEIPT), self.entry)
            self.store.publish(archive)
        with self.assertRaisesRegex(ValueError, 'profile'):
            self.store.receipt(self.entry['backup_id'])
        with self.assertRaisesRegex(ValueError, 'profile'):
            self.store.publish(archive)

    def test_remote_drill_rotation_and_trust(self):
        self.start_object_store()
        for days in range(10,0,-1):
            self.store.publish(self.fixture(days))
        latest = self.store.publish(self.fixture())
        self.assertEqual(self.store.local_limit(latest),3)
        with self.assertRaises(ValueError):
            self.store.prune(True)
        self.run_command = subprocess.run
        with patch('subprocess.run',side_effect=self.restore):
            self.assertEqual(self.store.drill(), latest)
        self.assertEqual(self.store.local_limit(latest),1)
        self.assertIsNone(self.store.proof(self.now+timedelta(days=9)))
        other = storage.Store(self.store.client,'ukmesh-test','different')
        self.assertIsNone(other.proof(self.now))
        self.server.files['test/snapshots/other'] = b'survives'
        before = self.store.list()
        expired = self.store.prune(False)
        self.assertTrue(expired)
        self.assertEqual(before,self.store.list())
        self.assertEqual(expired,self.store.prune(True))
        self.assertEqual(set(self.store.list()),set(before)-set(expired))
        self.assertEqual(self.server.files['test/snapshots/other'],b'survives')
        with patch.dict(os.environ,{'RESTORE_RECEIPT_VERIFY_KEY_SHA256':'0'*64}):
            with self.assertRaisesRegex(ValueError,'pin mismatch'):
                self.store.local_limit(latest)
        self.proof.write_text('{}')
        with self.assertRaises(subprocess.CalledProcessError):
            self.store.prune(True)

    def test_mounted_share_recovery_rotation_and_mount_loss(self):
        (self.root / '.meshcore-offsite-target').touch()
        with self.assertRaisesRegex(ValueError, 'different filesystem'):
            storage.MountedStore(self.root, self.root)
        ram = Path('/dev/shm')
        if not ram.is_dir() or ram.stat().st_dev == self.root.stat().st_dev:
            self.skipTest('needs a second disposable filesystem')
        with tempfile.TemporaryDirectory(dir=ram) as mounted:
            share = Path(mounted)
            marker = share / '.meshcore-offsite-target'
            with self.assertRaises(FileNotFoundError):
                storage.MountedStore(share,self.root)
            marker.touch()
            target = storage.MountedStore(share,self.root)
            for days in range(10,0,-1):
                target.publish(self.fixture(days))
            archive = self.fixture()
            latest = target.publish(archive)
            self.assertEqual(target.publish(archive),latest)
            self.assertEqual(target.local_limit(latest),3)
            self.run_command = subprocess.run
            with patch('subprocess.run',side_effect=self.restore):
                self.assertEqual(target.drill(),latest)
            self.assertEqual(target.local_limit(latest),1)
            with patch.dict(os.environ, BACKUP_PROFILE='ukmesh-dev'):
                with self.assertRaisesRegex(ValueError, 'profile'):
                    target.receipt(latest)
            with tempfile.TemporaryDirectory(dir=ram) as other:
                (Path(other) / '.meshcore-offsite-target').touch()
                self.assertIsNone(storage.MountedStore(Path(other), self.root).proof(self.now))
            expired = target.prune(False)
            self.assertTrue(expired)
            self.assertEqual(expired,target.prune(True))
            self.assertTrue(marker.exists())
            self.assertEqual((share / archive.name).read_bytes(),archive.read_bytes())
            (share / archive.name).unlink()
            (share / archive.name).symlink_to(archive)
            with self.assertRaises(OSError):
                target.receipt(latest)
            marker.unlink()
            with self.assertRaises(FileNotFoundError):
                storage.MountedStore(share,self.root)

    def test_multipart_corruption_and_partial_upload(self):
        self.start_object_store()
        archive = self.fixture(size=9*1024*1024)
        identity = self.store.publish(archive)
        self.assertTrue(self.server.multipart)
        self.assertEqual(self.store.publish(archive),identity)
        remote = self.store.prefix+archive.name
        self.server.files[remote] = self.server.files[remote][:-1]+b'X'
        with self.assertRaisesRegex(ValueError,'checksum'):
            self.store.drill()
        del self.server.files[self.store.prefix+identity+storage.RECEIPT]
        self.assertEqual(self.store.list(),[])
        archive.write_bytes(b'plaintext')
        with self.assertRaisesRegex(ValueError,'CMS'):
            self.store.publish(archive)
        with self.assertRaises(ValueError):
            storage.Store(self.store.client,'ukmesh-test','../other')

    def test_distinct_utc_periods(self):
        def at(day):
            return 'backup-'+day+'T120000Z-'+'b'*12
        names = [at((self.now-timedelta(days=n)).strftime('%Y%m%d')) for n in range(800)]
        expired = storage.rotation(names,names[600])
        kept = set(names)-set(expired)
        self.assertTrue(set(names[:7]).issubset(kept))
        self.assertIn(names[600],kept)
        self.assertEqual(len({name[7:13] for name in kept}),13)
        self.assertTrue(set(names[:7]).isdisjoint(expired))
        self.assertNotIn(names[-1],kept)


if __name__ == '__main__':
    unittest.main()
