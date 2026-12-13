"""Measure unpaced batch ingestion in a disposable SQLite database."""
import argparse,json,platform,statistics,tempfile,time
from pathlib import Path
from contextlib import closing
from pipeline.source import SyntheticSource
from pipeline.storage import initialize,connect,ingest,snapshot

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--events',type=int,default=100000);p.add_argument('--symbols',type=int,default=50);p.add_argument('--batch',type=int,default=1000);a=p.parse_args()
    if a.events<=0 or a.batch<=0:p.error('events and batch must be positive')
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'benchmark.sqlite3';source=SyntheticSource(a.symbols);initialize(path,source);times=[];start=time.perf_counter()
        with closing(connect(path)) as con:
            for i in range(0,a.events,a.batch):
                t=time.perf_counter();ingest(con,source,min(a.batch,a.events-i));times.append((time.perf_counter()-t)*1000)
        elapsed=time.perf_counter()-start;meta,_=snapshot(path)
        print(json.dumps({'python':platform.python_version(),'platform':platform.platform(),'symbols':a.symbols,'batch_size':a.batch,'source_records':meta['offset'],'unique_events':meta['accepted'],'duplicates':meta['duplicates'],'bars':meta['bars'],'elapsed_seconds':round(elapsed,3),'source_records_per_second':round(a.events/elapsed),'median_batch_ms':round(statistics.median(times),3),'max_batch_ms':round(max(times),3)},indent=2))
if __name__=='__main__':main()
