"""Compare an isolated topic's actual console-consumer JSONL dump to the genuine saved source."""
import argparse, json, collections
from rules import accepted
FIELDS=('stationName','lineName','timeToStation','timestamp')
def canonical(r):
    return tuple(r[k] for k in FIELDS)
p=argparse.ArgumentParser(); p.add_argument('source'); p.add_argument('consumer_jsonl'); a=p.parse_args()
with open(a.source,encoding='utf-8') as f: expected=collections.Counter(canonical(r) for r in json.load(f) if accepted(r))
with open(a.consumer_jsonl,encoding='utf-8') as f: rows=[json.loads(line) for line in f if line.strip()]
if not all(accepted(r) and set(r)==set(FIELDS) for r in rows): raise SystemExit('FAIL: invalid message or unexpected fields')
actual=collections.Counter(canonical(r) for r in rows)
print('Expected:',sum(expected.values()),'Actual:',sum(actual.values()),'Missing:',sum((expected-actual).values()),'Extra:',sum((actual-expected).values()))
if expected!=actual: raise SystemExit('FAIL: multiset mismatch')
print('PASS: all projected accepted records match, including intentional repeats')
