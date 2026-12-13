"""Single writer with paced batches and controlled fault injection."""
import threading,time
from collections import deque
from contextlib import closing
from .storage import connect,ingest,snapshot,SimulatedFailure

class Engine:
    def __init__(self,path,source,rate=1000):
        self.path=path; self.source=source; self.rate=rate
        self.lock=threading.Lock(); self.stop=threading.Event()
        self.status='paused'; self.error=''; self.fail_next=False
        self.failures=0; self.recoveries=0; self.batch_ms=0.; self.throughput=0.
        self.history=deque(maxlen=60); self.thread=threading.Thread(target=self.run,daemon=True)
        self.thread.start()

    def control(self,action,rate=None):
        with self.lock:
            if action=='rate':
                if type(rate) is not int or not 10<=rate<=20000: raise ValueError('Rate must be an integer from 10 to 20,000.')
                self.rate=rate
            elif action=='start' and self.status=='paused': self.status='running'
            elif action=='pause' and self.status=='running' and not self.fail_next: self.status='paused'
            elif action=='fail' and self.status=='running': self.fail_next=True
            elif action=='recover' and self.status=='failed':
                self.recoveries+=1; self.error=''; self.status='running'
            else: raise ValueError('Action is not available in the current state.')

    def run(self):
        while not self.stop.is_set():
            with self.lock:
                active=self.status=='running'; rate=self.rate; fail=self.fail_next
            if not active:
                self.stop.wait(.1); continue
            n=max(1,rate//10); start=time.monotonic()
            try:
                # Reopen each batch so recovery never depends on an in-memory cursor.
                with closing(connect(self.path)) as con: ingest(con,self.source,n,fail)
                elapsed=time.monotonic()-start
                duration=max(.1,elapsed)
                with self.lock:
                    self.batch_ms=elapsed*1000; self.throughput=n/duration
                    self.history.append(round(self.throughput)); self.error=''
                self.stop.wait(max(0,.1-elapsed))
            except Exception as exc:
                with self.lock:
                    self.status='failed'; self.fail_next=False; self.error=str(exc); self.failures+=1; self.throughput=0

    def state(self):
        meta,bars=snapshot(self.path)
        with self.lock:
            return {**meta,'latest_bars':bars,'status':self.status,'rate':self.rate,'error':self.error,
                    'pending_failure':self.fail_next,'failures':self.failures,'recoveries':self.recoveries,
                    'batch_ms':round(self.batch_ms,2),'throughput':round(self.throughput) if self.status=='running' else 0,
                    'history':list(self.history)}

    def close(self):
        self.stop.set(); self.thread.join(timeout=15)
