"""Print compact summaries of the original evidence; never invent missing values."""
import csv, json, pathlib, statistics, sys
base = pathlib.Path(__file__).resolve().parents[1] / 'evidence'

def load(name):
    raw = (base / name).read_text()
    return json.JSONDecoder().raw_decode(raw[raw.index('{'):])[0]

mode = sys.argv[1]
if mode == 'load':
    name = sys.argv[2] if len(sys.argv) > 2 else 'k8s-load-1050.log'
    r = load(name)
    print('Source:', name)
    for k in ['duration_seconds', 'target_rps', 'offered', 'success', 'errors',
              'dropped', 'success_rps', 'success_ratio', 'mean_ms', 'p50_ms',
              'p95_ms', 'p99_ms', 'url']:
        value = r[k]
        print(f'{k:20s}: {value:.6f}' if isinstance(value, float) else f'{k:20s}: {value}')
elif mode == 'locust':
    final = base / 'k8s-final-locust-500.json'
    if final.exists():
        r = json.loads(final.read_text())
        print('Locust final statistics; 300-second headless run')
        for key in ['success', 'errors', 'rps', 'mean_ms', 'p50_ms', 'p95_ms', 'p99_ms']:
            print(f'{key:24s}: {r[key]}')
        print('Response-time units: ms; dropped: not measured by closed model')
        raise SystemExit(0)
    name = sys.argv[2] if len(sys.argv) > 2 else 'k8s-final-locust-500_stats.csv'
    r = list(csv.DictReader((base / name).open()))[-1]
    print('Locust 5-minute run; source:', name)
    for key in ['Request Count', 'Failure Count', 'Requests/s', 'Average Response Time',
                '50%', '95%', '99%', 'Max Response Time']:
        print(f'{key:24s}: {r[key]}')
    print('Response-time units: ms; dropped: not measured by closed model')
elif mode == 'cache':
    trials = [(load(f'k8s-cache-off-{i}.log'), load(f'k8s-cache-on-{i}.log')) for i in range(1,4)]
    print('Kubernetes cache: same Pod; 3 pairs, 50 GET/s, 20 s each')
    print('Pair       off mean ms     on mean ms')
    for i, (off, on) in enumerate(trials, 1):
        print(f'{i:4d}       {off["mean_ms"]:11.4f}    {on["mean_ms"]:10.4f}')
    print('\nMedian across the three trials:')
    for key in ['mean_ms', 'p50_ms', 'p95_ms']:
        off = statistics.median(a[key] for a,b in trials)
        on = statistics.median(b[key] for a,b in trials)
        print(f'{key:8s} off={off:.4f} on={on:.4f} reduction={100*(off-on)/off:.2f}%')
    print('All HTTP counts and errors remain in the six original logs.')
else:
    raise SystemExit('Expected load, locust or cache')
