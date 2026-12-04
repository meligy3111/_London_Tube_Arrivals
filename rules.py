"""Shared offline/Spark contract; no source generation."""
import json, re, math
from pathlib import Path
SCHEMA = json.loads(Path(__file__).with_name('arrival.schema.json').read_text())
PROPS = SCHEMA['properties']
THRESHOLD = 120
WINDOW_MINUTES = 2
WATERMARK_MINUTES = 2
def valid_record(row):
    if not isinstance(row, dict): return False
    for k in ('stationName','lineName','timestamp'):
        value = row.get(k)
        if not isinstance(value, str) or re.search(PROPS[k]['pattern'], value) is None: return False
    eta = row.get('timeToStation')
    return (type(eta) in (int,float) and 0 <= eta <= 2147483647 and eta % 1 == 0)
def accepted(row):
    return valid_record(row) and row['timeToStation'] <= THRESHOLD
