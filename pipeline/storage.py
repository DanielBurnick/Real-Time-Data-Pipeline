"""Transactional event ingestion and event-time aggregation."""
import sqlite3
from contextlib import closing

SCHEMA = '''
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS events(
 event_id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, timestamp_ms INTEGER NOT NULL,
 price_cents INTEGER NOT NULL, size INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS bars(
 symbol TEXT NOT NULL, bucket_ms INTEGER NOT NULL,
 open_cents INTEGER NOT NULL, high_cents INTEGER NOT NULL, low_cents INTEGER NOT NULL,
 close_cents INTEGER NOT NULL, volume INTEGER NOT NULL, trades INTEGER NOT NULL,
 first_ms INTEGER NOT NULL, first_id INTEGER NOT NULL, last_ms INTEGER NOT NULL, last_id INTEGER NOT NULL,
 PRIMARY KEY(symbol, bucket_ms));
CREATE INDEX IF NOT EXISTS bars_time ON bars(bucket_ms DESC);
'''
UPSERT = '''INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(symbol,bucket_ms) DO UPDATE SET
 open_cents=CASE WHEN (excluded.first_ms,excluded.first_id)<(bars.first_ms,bars.first_id) THEN excluded.open_cents ELSE bars.open_cents END,
 high_cents=max(bars.high_cents,excluded.high_cents),
 low_cents=min(bars.low_cents,excluded.low_cents),
 close_cents=CASE WHEN (excluded.last_ms,excluded.last_id)>(bars.last_ms,bars.last_id) THEN excluded.close_cents ELSE bars.close_cents END,
 volume=bars.volume+excluded.volume, trades=bars.trades+1,
 first_id=CASE WHEN (excluded.first_ms,excluded.first_id)<(bars.first_ms,bars.first_id) THEN excluded.first_id ELSE bars.first_id END,
 first_ms=min(bars.first_ms,excluded.first_ms),
 last_id=CASE WHEN (excluded.last_ms,excluded.last_id)>(bars.last_ms,bars.last_id) THEN excluded.last_id ELSE bars.last_id END,
 last_ms=max(bars.last_ms,excluded.last_ms)'''

class SimulatedFailure(RuntimeError):
    pass

def connect(path):
    con=sqlite3.connect(path, timeout=10)
    con.row_factory=sqlite3.Row
    con.execute('PRAGMA busy_timeout=10000')
    con.execute('PRAGMA synchronous=FULL')
    return con

def initialize(path, source):
    with closing(connect(path)) as con, con:
        con.execute('PRAGMA journal_mode=WAL')
        con.executescript(SCHEMA)
        for key,value in [('offset',0),('duplicates',0),('accepted',0),('symbols',source.symbols),('source_rate',source.events_per_second)]:
            con.execute('INSERT OR IGNORE INTO metadata VALUES(?,?)',(key,value))
        meta=dict(con.execute('SELECT key,value FROM metadata').fetchall())
        if meta['symbols']!=source.symbols or meta['source_rate']!=source.events_per_second:
            raise ValueError('Source configuration differs from existing database. Choose a new --db path.')

def apply_event(con,e):
    if not con.execute('INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)',(e.event_id,e.symbol,e.timestamp_ms,e.price_cents,e.size)).rowcount:
        return False
    bucket=e.timestamp_ms//5000*5000
    con.execute(UPSERT,(e.symbol,bucket,e.price_cents,e.price_cents,e.price_cents,e.price_cents,e.size,1,e.timestamp_ms,e.event_id,e.timestamp_ms,e.event_id))
    return True

def ingest(con,source,count,fail=False):
    """One atomic batch: raw events, bars and cursor advance together."""
    try:
        con.execute('BEGIN IMMEDIATE')
        offset=con.execute("SELECT value FROM metadata WHERE key='offset'").fetchone()[0]
        accepted=0
        for i in range(count):
            accepted+=apply_event(con,source.event(offset+i))
            if fail and i==count//2:
                raise SimulatedFailure('Injected interruption before commit; batch rolled back.')
        for key,delta in [('offset',count),('accepted',accepted),('duplicates',count-accepted)]:
            con.execute('UPDATE metadata SET value=value+? WHERE key=?',(delta,key))
        con.commit()
        return accepted,count-accepted
    except BaseException:
        con.rollback()
        raise

def snapshot(path):
    with closing(connect(path)) as con:
        con.execute('BEGIN')
        meta=dict(con.execute('SELECT key,value FROM metadata').fetchall())
        meta['bars']=con.execute('SELECT count(*) FROM bars').fetchone()[0]
        rows=[dict(r) for r in con.execute('SELECT symbol,bucket_ms,open_cents,high_cents,low_cents,close_cents,volume,trades FROM bars ORDER BY bucket_ms DESC,symbol LIMIT 20')]
        return meta,rows
