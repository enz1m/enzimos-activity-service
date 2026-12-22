#!/usr/bin/env python3
"""Real socket/process checks; no desktop or installed service changes."""
import json, os, select, socket, stat, subprocess, tempfile, time, unittest
from pathlib import Path

BIN = Path(os.environ.get('ENZIMOS_ACTIVITYD', Path(__file__).resolve().parents[1] / 'target/release/enzimos-activityd'))

class Client:
    def __init__(self, path, role='publish', app_id='dev.enzim.Files'):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(6)
        self.socket.connect(str(path))
        self.file = self.socket.makefile('rb')
        self.send({'op': role, 'version': 1, **({'app_id': app_id} if role == 'publish' else {})})
        self.initial = self.read()
    def send(self, body):
        self.socket.sendall(json.dumps(body, separators=(',', ':')).encode() + b'\n')
    def read(self):
        body = self.file.readline()
        return json.loads(body) if body else None
    def upsert(self, job='copy', done=1, **fields):
        work = dict(job=job, label='Copying files', detail='3 items', state='running',
                    progress=dict(done=done, total=10, unit='bytes'), eta_ms=2000,
                    window_token='window-1')
        work.update(fields)
        self.send(dict(op='upsert', work=work))
        return self.read()
    def close(self):
        self.file.close(); self.socket.close()

class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='enzimos-activity-')
        self.dir = Path(self.tmp.name); self.dir.chmod(0o700)
        self.path = self.dir/'service.sock'; self.clients=[]
        self.start()
    def start(self):
        self.process = subprocess.Popen([str(BIN), '--socket', str(self.path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=dict(os.environ, DBUS_SESSION_BUS_ADDRESS='unix:path=/nonexistent-activity-test-bus'))
        until = time.monotonic()+5
        while True:
            if self.path.exists():
                with socket.socket(socket.AF_UNIX) as probe:
                    try:
                        probe.connect(str(self.path)); break
                    except ConnectionRefusedError: pass
            if self.process.poll() is not None: self.fail(self.process.communicate()[1].decode())
            if time.monotonic()>until: self.fail('daemon startup timeout')
            time.sleep(.01)
    def tearDown(self):
        for client in self.clients: client.close()
        if self.process.poll() is None: self.process.terminate()
        self.process.communicate(timeout=5)
        self.tmp.cleanup()
    def client(self, *args, **kw):
        c = Client(self.path, *args, **kw); self.clients.append(c); return c
    def snapshot(self, subscriber, count, predicate=lambda x: True):
        deadline = time.monotonic()+4
        while time.monotonic()<deadline:
            value = subscriber.read()
            if value and len(value['jobs'])==count and predicate(value): return value
        self.fail('matching snapshot missing')
    def test_publish_isolation_coalescing_and_disconnect(self):
        sub=self.client('subscribe'); a=self.client(); b=self.client(app_id='dev.enzim.Store')
        self.assertEqual(sub.initial['jobs'], [])
        self.assertEqual(a.upsert()['op'],'ack'); first=self.snapshot(sub,1)
        self.assertEqual(first['jobs'][0]['peer_pid'], os.getpid())
        self.assertNotIn('visibility', first['jobs'][0]['work'])
        self.assertEqual(a.upsert(visibility='always')['op'], 'ack')
        visible = self.snapshot(sub, 1, lambda x:x['jobs'][0]['work'].get('visibility') == 'always')
        self.assertEqual(visible['jobs'][0]['work']['progress']['done'], 1)
        self.assertEqual(a.upsert()['op'], 'ack')
        self.snapshot(sub, 1, lambda x:'visibility' not in x['jobs'][0]['work'])
        self.assertEqual(b.upsert(done=3)['op'],'ack'); both=self.snapshot(sub,2)
        self.assertEqual(len({x['id'] for x in both['jobs']}),2)
        self.assertFalse(a.upsert()['changed'])
        a.send(dict(op='heartbeat')); self.assertFalse(a.read()['changed'])
        a.send(dict(op='finish',job='unowned',outcome='succeeded'))
        self.assertEqual(a.read()['code'],'unknown_job')
        self.assertEqual(select.select([sub.socket], [], [], .1)[0], [])
        a.close(); self.clients.remove(a)
        remaining=self.snapshot(sub,1)
        self.assertEqual(remaining['jobs'][0]['app_id'],'dev.enzim.Store')
        self.assertGreater(remaining['revision'],both['revision'])
        self.assertEqual(b.upsert(progress=None, eta_ms=None, state='paused')['op'], 'ack')
        self.snapshot(sub, 1, lambda x:x['jobs'][0]['work']['state']=='paused')
        b.send(dict(op='finish',job='copy',outcome='failed'))
        self.assertEqual(b.read()['op'], 'ack')
        self.snapshot(sub, 1, lambda x:x['jobs'][0]['outcome']=='failed')
    def test_permissions_single_instance_and_stale_restart(self):
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode),0o600)
        duplicate=subprocess.run([str(BIN),'--socket',str(self.path)],capture_output=True,timeout=3)
        self.assertNotEqual(duplicate.returncode,0)
        self.assertIn(b'already running',duplicate.stderr)
        with tempfile.TemporaryDirectory(prefix='enzimos-other-broker-') as other:
            address = Path(other) / 'service.sock'
            with socket.socket(socket.AF_UNIX) as owner:
                owner.bind(str(address))
                owner.listen()
                before = address.stat().st_ino
                refused = subprocess.run([str(BIN), '--socket', str(address)],
                                         capture_output=True, timeout=3)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(address.stat().st_ino, before)
                self.assertIn(b'socket is already in use', refused.stderr)

        p=self.client(); p.upsert(); old=self.client('subscribe').initial
        self.process.kill(); self.process.communicate(timeout=3)
        self.assertTrue(self.path.exists())
        self.start(); new=self.client('subscribe').initial
        self.assertNotEqual(old['generation'],new['generation']); self.assertEqual(new['jobs'],[])
    def test_foreign_path_and_insecure_directory_refused(self):
        for mode, foreign in [(0o755,False),(0o700,True)]:
            other=self.dir/f'other{mode}';other.mkdir(mode=mode); path=other/'service.sock'
            if foreign:path.write_text('preserve')
            response=subprocess.run([str(BIN),'--socket',str(path)],capture_output=True,timeout=3)
            self.assertNotEqual(response.returncode,0)
            if foreign:self.assertEqual(path.read_text(),'preserve')

class LegacySocketTests(unittest.TestCase):
    """Neutral enzui-activity primary plus the deprecated enzimos-activity listener."""
    def test_both_paths_share_one_broker(self):
        with tempfile.TemporaryDirectory(prefix='enzimos-activity-') as tmp:
            base=Path(tmp); base.chmod(0o700)
            neutral=base/'enzui-activity'; legacy=base/'enzimos-activity'
            neutral.mkdir(mode=0o700); legacy.mkdir(mode=0o700)
            paths=[neutral/'service.sock', legacy/'service.sock']
            process=subprocess.Popen([str(BIN),'--socket',str(paths[0]),'--legacy-socket',str(paths[1])],stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=dict(os.environ, DBUS_SESSION_BUS_ADDRESS='unix:path=/nonexistent-activity-test-bus'))
            clients=[]
            try:
                until=time.monotonic()+5
                while not all(p.exists() for p in paths):
                    if process.poll() is not None: self.fail(process.communicate()[1].decode())
                    if time.monotonic()>until: self.fail('daemon startup timeout')
                    time.sleep(.01)
                for path in paths: self.assertEqual(stat.S_IMODE(path.stat().st_mode),0o600)
                sub=Client(paths[0],'subscribe'); clients.append(sub)
                old=Client(paths[1]); clients.append(old)
                self.assertEqual(old.upsert()['op'],'ack')
                deadline=time.monotonic()+4
                while time.monotonic()<deadline:
                    snap=sub.read()
                    if snap and len(snap['jobs'])==1: break
                else: self.fail('legacy publisher not visible on neutral socket')
                (base/'x').mkdir(mode=0o700)
                duplicate=subprocess.run([str(BIN),'--socket',str(base/'x'/'service.sock'),'--legacy-socket',str(paths[1])],capture_output=True,timeout=3)
                self.assertNotEqual(duplicate.returncode,0)
            finally:
                for c in clients: c.close()
                process.terminate(); process.communicate(timeout=5)
            self.assertFalse(any(p.exists() for p in paths))

if __name__=='__main__': unittest.main(verbosity=2)
