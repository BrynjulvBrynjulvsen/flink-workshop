"""Deterministic lifecycle and observer coverage; runs inside the demo-api image."""
import json
import sys
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
sys.path.insert(0, '/app')
from seeder import Seeder
from observation import TopicReader


class Producer:
    def __init__(self, fail=False):
        self.rows = []
        self.fail = fail

    def send(self, topic, payload):
        if self.fail:
            raise RuntimeError('broker disconnected')
        self.rows.append(json.loads(payload))
        return SimpleNamespace(get=lambda timeout: None)

    def close(self, timeout):
        pass


class Tests(unittest.TestCase):
    def test_start_rate_pause_resume_and_unique_ids(self):
        producer = Producer()
        seed = Seeder(lambda: producer)
        self.assertFalse(seed.status()['running'])
        with self.assertRaises(ValueError):
            seed.start(0)
        seed.start(20)
        time.sleep(.2)
        thread = seed.thread
        seed.start(5)
        self.assertIs(seed.thread, thread)
        self.assertEqual(seed.status()['rate'], 5)
        paused = seed.pause()
        count = len(producer.rows)
        self.assertFalse(paused['running'])
        self.assertEqual(paused['sent'], count)
        time.sleep(.2)
        self.assertEqual(len(producer.rows), count)
        seed.start(20)
        time.sleep(.1)
        seed.pause()
        self.assertEqual(len({r['order_id'] for r in producer.rows}), len(producer.rows))

    def test_failure_stops_and_surfaces_error(self):
        seed = Seeder(lambda: Producer(fail=True))
        seed.start(5)
        seed.thread.join(2)
        self.assertFalse(seed.status()['running'])
        self.assertEqual(seed.status()['sent'], 0)
        self.assertIn('broker disconnected', seed.status()['error'])

    def test_observer_beyond_1000_keeps_sparse_keys_and_bounded_history(self):
        rows = [SimpleNamespace(offset=i, key=json.dumps({'region': 'Bergen' if i == 0 else 'Oslo'}).encode(),
                                value=json.dumps({'region': 'Bergen' if i == 0 else 'Oslo', 'revenue': i}).encode()) for i in range(1500)]
        rows[0].value = b'{"region":"Bergen","revenue":0,"order_id":"o-1"}'
        class Consumer:
            pos = 0
            def assign(self, partitions): pass
            def beginning_offsets(self, ps): return {p: 0 for p in ps}
            def end_offsets(self, ps): return {p: len(rows) for p in ps}
            def position(self, p): return self.pos
            def seek(self, p, pos): self.pos = pos
            def poll(self, **kwargs):
                batch = rows[self.pos:self.pos + 300]
                self.pos += len(batch)
                return {0: batch}
        with patch('observation.KafkaConsumer', return_value=Consumer()):
            reader = TopicReader('region-totals')
            result = reader.snapshot()
            self.assertEqual(result['count'], 1500)
            self.assertEqual(len(result['records']), 100)
            self.assertEqual(result['fixtureIds'], ['o-1'])
            self.assertEqual({r['region']: r['revenue'] for r in result['latest']}, {'Bergen': 0, 'Oslo': 1499})
            self.assertEqual(reader.snapshot(), result)
            rows.append(SimpleNamespace(offset=1500, key=b'{"region":"Oslo"}', value=None))
            self.assertEqual(reader.snapshot()['latest'], [{'region': 'Bergen', 'revenue': 0, 'order_id': 'o-1'}])


if __name__ == '__main__':
    unittest.main()
