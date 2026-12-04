"""Expected counts for a genuine saved API response; NOT a streaming test."""
import argparse, json, collections, datetime
from decimal import Decimal, ROUND_HALF_UP
from rules import accepted, WINDOW_MINUTES

def summarize(rows):
    if not isinstance(rows,list): raise ValueError('Expected a JSON array')
    station=collections.Counter(); lines=collections.defaultdict(list)
    for r in rows:
        if not accepted(r): continue
        dt=datetime.datetime.fromisoformat(r['timestamp'].replace('Z','+00:00'))
        start=dt.replace(minute=dt.minute//WINDOW_MINUTES*WINDOW_MINUTES,second=0,microsecond=0).isoformat()
        station[start,r['stationName']]+=1; lines[start,'Victoria'].append(int(r['timeToStation']))
    return {'total':len(rows),'kept':sum(station.values()),'dropped':len(rows)-sum(station.values()),
            'stations':[{'window_start_utc':w,'station':s,'imminent_predictions':n} for (w,s),n in sorted(station.items())],
            'lines':[{'window_start_utc':w,'line':l,'avg_imminent_eta_seconds':str((Decimal(sum(v))/len(v)).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP)),'prediction_count':len(v)} for (w,l),v in sorted(lines.items())]}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('file');a=p.parse_args()
    with open(a.file,encoding='utf-8') as f: result=summarize(json.load(f))
    print('Powered by TfL Open Data');print(json.dumps(result,indent=2,ensure_ascii=False))
