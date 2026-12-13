"""Run a localhost-only browser dashboard. Python 3.10+, standard library only."""
import argparse,json,webbrowser,threading,errno
import sys
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pipeline.source import SyntheticSource
from pipeline.storage import initialize
from pipeline.engine import Engine

ROOT=Path(__file__).resolve().parent

def bind_server(handler, port=None):
    """Prefer 8765; fall back to an OS-assigned port on a bind conflict.

    An explicit port (including 0 for OS selection) is always honored.
    """
    if port is not None:
        return ThreadingHTTPServer(('127.0.0.1', port), handler)
    try:
        return ThreadingHTTPServer(('127.0.0.1', 8765), handler)
    except OSError as exc:
        if exc.errno not in (errno.EADDRINUSE, errno.EACCES, errno.EPERM, 10013, 10048) and getattr(exc, 'winerror', None) not in (10013, 10048):
            raise
        print('Default port 8765 unavailable; selecting a free local port.', file=sys.stderr, flush=True)
        return ThreadingHTTPServer(('127.0.0.1', 0), handler)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db',type=Path,default=ROOT/'data'/'demo.sqlite3')
    parser.add_argument('--symbols',type=int,default=50)
    parser.add_argument('--rate',type=int,default=1000,help='Initial target source records/sec (10–20000)')
    parser.add_argument('--port',type=int,default=None,help='Local port (default: 8765 with automatic fallback; 0 selects a free port)')
    parser.add_argument('--no-browser',action='store_true')
    args=parser.parse_args()
    if not 10<=args.rate<=20000: parser.error('--rate must be 10–20000')
    if args.port is not None and not 0<=args.port<=65535: parser.error('--port must be 0–65535')
    args.db.parent.mkdir(parents=True,exist_ok=True)
    source=SyntheticSource(args.symbols)
    initialize(args.db,source)
    engine=Engine(args.db,source,args.rate)
    class Handler(BaseHTTPRequestHandler):
        def reply(self,data,code=200,kind='application/json'):
            if isinstance(data,dict): data=json.dumps(data).encode()
            self.send_response(code); self.send_header('Content-Type',kind); self.send_header('Content-Length',str(len(data))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.end_headers(); self.wfile.write(data)
        def valid_host(self):
            port=self.server.server_port
            return self.headers.get('Host') in (f'127.0.0.1:{port}',f'localhost:{port}')
        def do_GET(self):
            if not self.valid_host(): return self.reply({'error':'Invalid host'},403)
            if self.path=='/': self.reply((ROOT/'web'/'index.html').read_bytes(),kind='text/html; charset=utf-8')
            elif self.path=='/api/state': self.reply(engine.state())
            else: self.reply({'error':'Not found'},404)
        def do_POST(self):
            if not self.valid_host(): return self.reply({'error':'Invalid host'},403)
            if self.path!='/api/control': return self.reply({'error':'Not found'},404)
            # No cross-origin control requests; dashboard is local-only.
            if self.headers.get('Origin') not in (None,f'http://127.0.0.1:{self.server.server_port}',f'http://localhost:{self.server.server_port}'):
                return self.reply({'error':'Invalid origin'},403)
            try:
                length=int(self.headers.get('Content-Length','0'))
                if not 0<length<=4096 or self.headers.get_content_type()!='application/json': raise ValueError('Invalid JSON request')
                payload=json.loads(self.rfile.read(length)); engine.control(payload['action'],payload.get('rate')); self.reply({'ok':True})
            except (ValueError,KeyError,TypeError,AttributeError) as exc: self.reply({'error':str(exc)},400)
        def log_message(self,*args): pass
    try:
        with bind_server(Handler,args.port) as server:
            url=f'http://127.0.0.1:{server.server_port}'; print(f'Dashboard: {url}\nDatabase: {args.db}\nPress Ctrl+C to stop.',flush=True)
            if not args.no_browser: threading.Timer(.4,lambda:webbrowser.open(url)).start()
            try: server.serve_forever()
            except KeyboardInterrupt: pass
    except OSError as exc:
        parser.exit(1, f'Cannot start local server: {exc}\nTry python main.py --port 0\n')
    finally: engine.close()

if __name__=='__main__': main()
