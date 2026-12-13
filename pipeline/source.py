"""A deterministic, replayable source; no external data or credentials."""
from dataclasses import dataclass

EPOCH_MS = 1767225600000  # 2026-01-01 UTC, synthetic clock

@dataclass(frozen=True)
class Event:
    event_id: int
    symbol: str
    timestamp_ms: int
    price_cents: int
    size: int

class SyntheticSource:
    def __init__(self, symbols=50, events_per_second=1000):
        if not 1 <= symbols <= 1000 or not 1 <= events_per_second <= 100000:
            raise ValueError('Invalid source configuration')
        self.symbols = symbols
        self.events_per_second = events_per_second

    def event(self, offset):
        # Every 37th source record replays the preceding event exactly.
        i = offset - 1 if offset > 0 and offset % 37 == 0 else offset
        symbol = i % self.symbols
        # Late arrivals intentionally cross five-second boundaries.
        timestamp = EPOCH_MS + i * 1000 // self.events_per_second
        if i and i % 53 == 0:
            timestamp = max(EPOCH_MS, timestamp - 6500)
        price = 10000 + symbol * 17 + (i * 7919 % 401) - 200
        return Event(i, f'SIM{symbol:04}', timestamp, price, 1 + i * 31 % 100)
