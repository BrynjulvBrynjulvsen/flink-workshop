"""Independent, explicitly started shuffled source. Expected labels never enter Kafka."""
import json
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from seeder import Seeder

CORPUS = [json.loads(line) for line in Path('/workspace/data/comments/comments.jsonl').read_text().splitlines()]


class CommentSeeder(Seeder):
    def __init__(self):
        super().__init__()
        self.rate, self.mode, self.seed, self.size = .2, 'once', 42, 12

    def status(self):
        return {**super().status(), 'mode': self.mode, 'seed': self.seed, 'size': self.size}

    def start(self, rate=.2, mode='once', seed=42, size=12):
        if type(rate) not in (int, float) or rate not in (.2, 1, 5):
            raise ValueError('Comment rate must be 0.2, 1 or 5 per second.')
        if mode not in ('once', 'loop') or type(seed) is not int or not 0 <= seed <= 999999:
            raise ValueError('Choose once/loop and an integer shuffle seed from 0 to 999999.')
        if type(size) is not int or size not in (12, len(CORPUS)):
            raise ValueError('Choose the 12-case discussion sample or the full corpus.')
        with self.control:
            with self.lock:
                if self.thread and self.thread.is_alive():
                    if (mode, seed, size) != (self.mode, self.seed, self.size):
                        raise ValueError('Pause comments before changing the shuffle, mode or corpus.')
                    self.rate = rate
                else:
                    self.rate, self.mode, self.seed, self.size = rate, mode, seed, size
                    self.stop.clear(); self.sent = 0; self.error = None; self.last_ack = None
                    self.run_id = uuid.uuid4().hex[:12]
                    self.thread = threading.Thread(target=self.produce, daemon=True)
                    self.thread.start()
            return self.status()

    def produce(self):
        producer = None
        try:
            producer = self.producer_factory()
            rng = random.Random(self.seed)
            while not self.stop.is_set():
                batch = CORPUS[:self.size].copy(); rng.shuffle(batch)
                for fixture in batch:
                    if self.stop.is_set():
                        break
                    started = time.monotonic()
                    now = datetime.now(timezone.utc).isoformat()
                    value = {'event_id': f'comment-{self.run_id}-{self.sent+1}',
                             'fixture_id': fixture['id'], 'run_id': self.run_id,
                             'original_comment': fixture['comment'], 'emitted_at': now}
                    producer.send('customer-comments', json.dumps(value).encode()).get(timeout=15)
                    with self.lock:
                        self.sent += 1; self.last_ack = now; delay = 1 / self.rate
                    self.stop.wait(max(0, delay - (time.monotonic() - started)))
                if self.mode == 'once':
                    break
        except Exception as error:
            with self.lock:
                self.error = f'Comment source stopped: {error}'
        finally:
            if producer:
                try:
                    producer.close(timeout=10)
                except Exception as error:
                    with self.lock:
                        self.error = f'Comment source close failed: {error}'


COMMENTS = CommentSeeder()
