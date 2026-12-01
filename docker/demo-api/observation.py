"""Incremental Kafka observations: bounded history, complete latest values per key."""
import json
import threading
import time
from collections import deque
from pathlib import Path
from kafka import KafkaConsumer, TopicPartition


FIXTURE_IDS = {json.loads(line)['order_id']
               for path in Path('/workspace/data').glob('*.jsonl')
               for line in path.read_text().splitlines() if line.strip()}


class TopicReader:
    def __init__(self, topic, materialize=True):
        self.topic = topic
        self.materialize = materialize
        self.lock = threading.Lock()
        self.consumer = None
        self.beginning = None
        self.reset()

    def reset(self):
        self.rows = deque(maxlen=100)
        self.latest = {}
        self.count = 0
        self.has_stream = False
        self.fixture_ids = set()

    def snapshot(self):
        with self.lock:
            if self.consumer is None:
                self.consumer = KafkaConsumer(bootstrap_servers='kafka:9092', enable_auto_commit=False,
                                              request_timeout_ms=10000, api_version=(2, 6, 0))
                self.partition = TopicPartition(self.topic, 0)
                self.consumer.assign([self.partition])
            c, p = self.consumer, self.partition
            begin = c.beginning_offsets([p])[p]
            end = c.end_offsets([p])[p]
            if self.beginning != begin or c.position(p) > end:
                self.reset()
                self.beginning = begin
                c.seek(p, begin)
            deadline = time.monotonic() + 15
            while c.position(p) < end:
                if time.monotonic() > deadline:
                    raise RuntimeError('Kafka observer is catching up. Refresh again; partial results are not displayed.')
                for batch in c.poll(timeout_ms=500, max_records=1000).values():
                    for record in batch:
                        if record.offset >= end:
                            continue
                        try:
                            key = json.loads(record.key) if record.key else None
                            value = json.loads(record.value) if record.value else None
                        except Exception:
                            c.seek(p, record.offset)
                            raise
                        self.rows.append({'offset': record.offset, 'key': key, 'value': value})
                        self.count += 1
                        if isinstance(value, dict) and str(value.get('order_id', '')).startswith('live-'):
                            self.has_stream = True
                        if isinstance(value, dict) and value.get('order_id') in FIXTURE_IDS:
                            self.fixture_ids.add(value['order_id'])
                        if key is not None and self.materialize:
                            encoded = json.dumps(key, sort_keys=True)
                            if value is None:
                                self.latest.pop(encoded, None)
                            else:
                                self.latest[encoded] = value
            # Poll may fetch records beyond this snapshot's end; consume those next time.
            c.seek(p, end)
            return {'records': list(self.rows), 'count': self.count,
                    'latest': list(self.latest.values()), 'hasStream': self.has_stream, 'fixtureIds': sorted(self.fixture_ids)}


READERS = {topic: TopicReader(topic) for topic in ('orders', 'paid-orders', 'revenue-windows', 'region-totals')}
READERS.update({topic: TopicReader(topic, materialize=False) for topic in
                ('customer-comments', 'enriched-comments', 'feedback-decisions', 'feedback-predictions')})
