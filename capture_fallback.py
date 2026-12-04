"""Save the actual response bytes; never generate arrivals."""
import argparse, json, urllib.request, pathlib, datetime, hashlib
p=argparse.ArgumentParser(); p.add_argument('output',nargs='?',default='fallback/victoria-arrivals.json'); a=p.parse_args()
url='https://api.tfl.gov.uk/Line/victoria/Arrivals'
req=urllib.request.Request(url,headers={'User-Agent':'University-TubeArrivals-Project19/1.0','Accept':'application/json'})
with urllib.request.urlopen(req,timeout=30) as r: data=r.read()
records=json.loads(data)
if not isinstance(records,list) or not records: raise SystemExit('Empty/non-array source response; retry when trains run.')
path=pathlib.Path(a.output); path.parent.mkdir(parents=True,exist_ok=True); path.write_bytes(data)
meta={'url':url,'captured_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'records':len(records),'sha256':hashlib.sha256(data).hexdigest()}
path.with_suffix('.meta.txt').write_text(json.dumps(meta,indent=2)+'\n',encoding='utf-8'); print(meta)
