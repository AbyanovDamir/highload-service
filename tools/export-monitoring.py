"""Archive the exact Prometheus range queries used in the three dashboards."""
import json,pathlib,urllib.parse,urllib.request
root=pathlib.Path(__file__).resolve().parents[1]
r=json.loads((root/'evidence/final-results.json').read_text())
dest=root/'evidence/prometheus-ranges';dest.mkdir(exist_ok=True)
for path in sorted((root/'dashboards').glob('*.json')):
    dashboard=json.loads(path.read_text())
    for panel in dashboard['panels']:
        query=panel['targets'][0]['expr']
        params={'query':query,'start':r['from_ms']/1000,'end':r['to_ms']/1000,'step':5}
        with urllib.request.urlopen('http://127.0.0.1:19090/api/v1/query_range?'+urllib.parse.urlencode(params),timeout=30) as response:
            data=json.load(response)
        assert data['status']=='success',data
        out={'dashboard':dashboard['uid'],'panel':panel['title'],'parameters':params,'response':data}
        (dest/f'{path.stem}-{panel["id"]}.json').write_text(json.dumps(out,ensure_ascii=False,indent=2))
        print(dashboard['uid'],panel['id'],'series',len(data['data']['result']),flush=True)
