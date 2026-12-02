from locust import FastHttpUser, task, constant_throughput, events
import json
import random
import time
import os
import gevent

TASK_RATE = float(os.getenv('TASKS_PER_SECOND', '10'))
# Prepare reproducible payload values outside the measured request path.
# 10 of 200 values are anomalies. Refresh timestamps once per second.
_rng = random.Random(42)
_values = [(_rng.uniform(20, 80), _rng.gauss(900 if i % 20 == 0 else 500,
           20 if i % 20 == 0 else 30)) for i in range(200)]
_second, _bodies = 0, []

def bodies():
    global _second, _bodies
    now = int(time.time())
    if now != _second:
        _bodies = [('{"timestamp":%d,"cpu":%.3f,"rps":%.3f}' %
                    (now, cpu, rps)).encode() for cpu, rps in _values]
        _second = now
    return _bodies

@events.quitting.add_listener
def save_final_statistics(environment, **kwargs):
    destination = os.getenv('LOCUST_RESULT_JSON')
    if not destination:
        return
    stats = environment.stats.total
    with open(destination, 'w') as stream:
        json.dump({'success': stats.num_requests - stats.num_failures,
                   'errors': stats.num_failures, 'rps': stats.total_rps,
                   'mean_ms': stats.avg_response_time,
                   'p50_ms': stats.get_response_time_percentile(0.50),
                   'p95_ms': stats.get_response_time_percentile(0.95),
                   'p99_ms': stats.get_response_time_percentile(0.99),
                   'duration_seconds': stats.last_request_timestamp - stats.start_time,
                   'dropped': None}, stream, indent=2)

class MetricsUser(FastHttpUser):
    # 100 users x 10 tasks/s target 1000 RPS while response time permits.
    wait_time = constant_throughput(TASK_RATE)

    def on_start(self):
        self.request_count = random.randrange(200)
        gevent.sleep(random.uniform(0, 1 / TASK_RATE))

    @task
    def ingest(self):
        self.request_count += 1
        headers = {'Host': 'service.local', 'Content-Type': 'application/json'}
        # Periodically reconnect so Service can route to new HPA replicas.
        if self.request_count % 50 == 0:
            headers['Connection'] = 'close'
        self.client.post('/ingest', headers=headers,
                         data=bodies()[self.request_count % 200])
