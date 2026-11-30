"""An explicitly started order stream. Paused on process startup; no browser timer produces data."""
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer


class Seeder:
    def __init__(self, producer_factory=None):
        self.producer_factory = producer_factory or (lambda: KafkaProducer(
            bootstrap_servers='kafka:9092', acks='all', api_version=(2, 6, 0),
            request_timeout_ms=10000, max_block_ms=10000))
        self.lock = threading.Lock()
        self.control = threading.Lock()
        self.stop = threading.Event()
        self.thread = None
        self.rate = 5
        self.sent = 0
        self.error = None
        self.run_id = None
        self.last_ack = None

    def status(self):
        with self.lock:
            return {'running': bool(self.thread and self.thread.is_alive()),
                    'rate': self.rate, 'sent': self.sent, 'error': self.error,
                    'runId': self.run_id, 'lastAcknowledgedAt': self.last_ack}

    def start(self, rate):
        with self.control:
            return self._start(rate)

    def _start(self, rate):
        if type(rate) is not int or rate not in (1, 5, 20):
            raise ValueError('Choose 1, 5 or 20 events per second.')
        with self.lock:
            self.rate = rate
            if not self.thread or not self.thread.is_alive():
                self.stop.clear()
                self.sent = 0
                self.error = None
                self.run_id = uuid.uuid4().hex[:12]
                self.last_ack = None
                self.thread = threading.Thread(target=self.produce, daemon=True)
                self.thread.start()
        return self.status()

    @staticmethod
    def order(run_id, number):
        # Every seventh event arrives two seconds out of order, within the SQL's 5s watermark delay.
        at = datetime.now(timezone.utc) - timedelta(seconds=2 if number % 7 == 0 else 0)
        return {'order_id': f'live-{run_id}-{number}',
                'region': ('Oslo', 'Bergen', 'Trondheim')[(number - 1) % 3],
                'status': 'CANCELLED' if number % 5 == 0 else 'PAID',
                'amount': 10 + (number % 20) * 5,
                'event_time': at.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3]}

    def produce(self):
        producer = None
        try:
            producer = self.producer_factory()
            while not self.stop.is_set():
                started = time.monotonic()
                with self.lock:
                    value = self.order(self.run_id, self.sent + 1)
                producer.send('orders', json.dumps(value).encode()).get(timeout=15)
                with self.lock:
                    self.sent += 1
                    self.last_ack = datetime.now(timezone.utc).isoformat()
                    delay = 1 / self.rate
                # No catch-up bursts after a slow broker.
                self.stop.wait(max(0, delay - (time.monotonic() - started)))
        except Exception as error:
            with self.lock:
                self.error = f'Producer stopped: {type(error).__name__}: {error}. Inspect input before restarting.'
        finally:
            if producer:
                try:
                    producer.close(timeout=10)
                except Exception as error:
                    with self.lock:
                        self.error = f'Producer close failed: {error}. Inspect input before restarting.'

    def pause(self):
        with self.control:
            return self._pause()

    def _pause(self):
        self.stop.set()
        if self.thread:
            self.thread.join(timeout=30)
            if self.thread.is_alive():
                raise RuntimeError('Producer is still finishing an in-flight send. Check status before continuing.')
        return self.status()


SEEDER = Seeder()
