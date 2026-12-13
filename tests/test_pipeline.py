import tempfile,unittest,sqlite3
from pathlib import Path
from contextlib import closing
from pipeline.source import Event,SyntheticSource
from pipeline.storage import initialize,connect,apply_event,ingest,snapshot,SimulatedFailure

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'test.sqlite3';self.source=SyntheticSource(5);initialize(self.path,self.source)
    def test_ohlcv_out_of_order_and_ties(self):
        with closing(connect(self.path)) as c,c:
            for e in [Event(3,'A',4000,120,5),Event(2,'A',1000,90,2),Event(1,'A',1000,100,3),Event(4,'A',4000,110,4),Event(5,'A',5000,130,7)]:self.assertTrue(apply_event(c,e))
            self.assertFalse(apply_event(c,Event(3,'A',4000,120,5)))
            b=c.execute('SELECT open_cents,high_cents,low_cents,close_cents,volume,trades FROM bars WHERE bucket_ms=0').fetchone()
            self.assertEqual(tuple(b),(100,120,90,110,14,4));self.assertEqual(c.execute('SELECT count(*) FROM bars').fetchone()[0],2)
    def test_duplicate_reconciliation(self):
        with closing(connect(self.path)) as c: self.assertEqual(ingest(c,self.source,100),(98,2))
        m,_=snapshot(self.path);self.assertEqual(m['offset'],100);self.assertEqual(m['accepted']+m['duplicates'],100)
        with closing(connect(self.path)) as c:
            self.assertEqual(c.execute('SELECT count(*) FROM events').fetchone()[0],98);self.assertEqual(c.execute('SELECT sum(trades) FROM bars').fetchone()[0],98)
    def test_recovery_matches_uninterrupted_run(self):
        with closing(connect(self.path)) as c:ingest(c,self.source,100)
        with closing(connect(self.path)) as c:
            with self.assertRaises(SimulatedFailure):ingest(c,self.source,200,True)
        m,_=snapshot(self.path);self.assertEqual(m['offset'],100)
        with closing(connect(self.path)) as c:ingest(c,self.source,7000)
        other=Path(self.tmp.name)/'baseline.sqlite3';initialize(other,self.source)
        with closing(connect(other)) as c:ingest(c,self.source,7100)
        with closing(connect(self.path)) as a,closing(connect(other)) as b:
            for table,order in [('events','event_id'),('bars','symbol,bucket_ms'),('metadata','key')]:
                self.assertEqual(a.execute(f'SELECT * FROM {table} ORDER BY {order}').fetchall(),b.execute(f'SELECT * FROM {table} ORDER BY {order}').fetchall())
    def test_uncommitted_connection_close_rolls_back(self):
        with closing(connect(self.path)) as c:
            c.execute('BEGIN IMMEDIATE');apply_event(c,self.source.event(0));c.execute("UPDATE metadata SET value=1 WHERE key='offset'")
        with closing(connect(self.path)) as c:
            self.assertEqual(c.execute('SELECT count(*) FROM events').fetchone()[0],0)
        self.assertEqual(snapshot(self.path)[0]['offset'],0)
    def test_config_guard(self):
        with self.assertRaises(ValueError):initialize(self.path,SyntheticSource(6))
    def test_late_arrivals_match_reference(self):
        with closing(connect(self.path)) as c:
            ingest(c,self.source,12000)
            groups={}
            for e in c.execute('SELECT * FROM events ORDER BY timestamp_ms,event_id'):
                groups.setdefault((e['symbol'],e['timestamp_ms']//5000*5000),[]).append(e)
            for b in c.execute('SELECT * FROM bars'):
                es=groups.pop((b['symbol'],b['bucket_ms']));prices=[e['price_cents'] for e in es]
                self.assertEqual((b['open_cents'],b['high_cents'],b['low_cents'],b['close_cents'],b['volume'],b['trades']),(prices[0],max(prices),min(prices),prices[-1],sum(e['size'] for e in es),len(es)))
            self.assertFalse(groups)
if __name__=='__main__':unittest.main()
