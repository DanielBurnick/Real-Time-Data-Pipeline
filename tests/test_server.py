"""Check automatic port selection and restart through the actual HTTP entry point."""
import json
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.request import Request, urlopen
from urllib.error import HTTPError
import errno
from main import bind_server
from pipeline.storage import connect

ROOT = Path(__file__).resolve().parents[1]


class ServerTests(unittest.TestCase):
    def test_default_port_fallback(self):
        real = ThreadingHTTPServer
        with patch('main.ThreadingHTTPServer', side_effect=[OSError(errno.EACCES, 'reserved port'), real(('127.0.0.1', 0), BaseHTTPRequestHandler)]) as factory:
            with bind_server(BaseHTTPRequestHandler) as server:
                self.assertGreater(server.server_port, 0)
                self.assertEqual(factory.call_args_list[0].args[0], ('127.0.0.1', 8765))
                self.assertEqual(factory.call_args_list[1].args[0], ('127.0.0.1', 0))

    def test_explicit_port_does_not_silently_fallback(self):
        with patch('main.ThreadingHTTPServer', side_effect=OSError(errno.EADDRINUSE, 'busy')) as factory:
            with self.assertRaises(OSError):
                bind_server(BaseHTTPRequestHandler, 18765)
            self.assertEqual(factory.call_count, 1)

    def launch(self, path):
        proc = subprocess.Popen([sys.executable, str(ROOT/'main.py'), '--db', str(path), '--port', '0', '--no-browser'], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=ROOT)
        self.addCleanup(self.stop_process, proc)
        lines = queue.Queue()
        def read():
            for line in proc.stdout:
                lines.put(line.strip())
        threading.Thread(target=read, daemon=True).start()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                line = lines.get(timeout=.25)
            except queue.Empty:
                if proc.poll() is not None:
                    self.fail('Server exited before reporting URL')
                continue
            if line.startswith('Dashboard: '):
                return proc, line.split('Dashboard: ', 1)[1]
        self.fail('Server startup timed out')

    @staticmethod
    def stop_process(proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait(timeout=5)
        if proc.stdout and not proc.stdout.closed:
            proc.stdout.close()

    def state(self, url):
        with urlopen(url+'/api/state', timeout=5) as r:
            return json.load(r)

    def control(self, url, action, origin=None):
        req = Request(url+'/api/control', data=json.dumps({'action':action}).encode(), headers={'Content-Type':'application/json','Origin': origin or url})
        with urlopen(req, timeout=5) as r:
            return json.load(r)

    def wait_for(self, url, predicate):
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            s=self.state(url)
            if predicate(s): return s
            time.sleep(.05)
        self.fail('Expected state not reached')

    def test_http_controls_and_process_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'restart.sqlite3'
            p,url=self.launch(path)
            try:
                with urlopen(url+'/', timeout=5) as r:
                    self.assertIn(b'Real-Time Pipeline Monitor',r.read())
                with self.assertRaises(HTTPError) as err:
                    self.control(url,'start','https://example.invalid')
                self.assertEqual(err.exception.code,403)
                self.control(url,'start')
                self.wait_for(url,lambda s:s['offset']>=200)
                self.control(url,'fail')
                failed=self.wait_for(url,lambda s:s['status']=='failed')
                self.assertEqual(failed['failures'],1)
                self.control(url,'recover')
                self.wait_for(url,lambda s:s['offset']>failed['offset'])
                self.control(url,'pause')
                self.wait_for(url,lambda s:s['status']=='paused')
            finally:
                self.stop_process(p)
            # Read the durable checkpoint after process exit, not a racing UI snapshot.
            with closing(connect(path)) as con:
                before=dict(con.execute('SELECT key,value FROM metadata'))
                bars=con.execute('SELECT count(*) FROM bars').fetchone()[0]
            p,url=self.launch(path)
            try:
                s=self.state(url)
                for key in ('offset','accepted','duplicates'):
                    self.assertEqual(s[key],before[key])
                self.assertEqual(s['bars'],bars)
                self.assertEqual(s['recoveries'],0)
                self.control(url,'start')
                s=self.wait_for(url,lambda s:s['offset']>=before['offset']+200)
                self.assertEqual(s['offset'],s['accepted']+s['duplicates'])
            finally:
                self.stop_process(p)

if __name__=='__main__': unittest.main()
