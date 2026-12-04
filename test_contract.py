"""Synthetic boundary assertions only. Never feed these to the live pipeline or Kafka."""
import unittest, json, pathlib, datetime, re
from rules import SCHEMA, valid_record, accepted
from verify_snapshot import summarize
BASE={'stationName':'TEST ONLY','lineName':'Victoria','timestamp':'2024-02-29T23:59:59.123456789Z','timeToStation':60}
class ContractTests(unittest.TestCase):
    def test_eta(self):
        for eta,want in [(0,True),(1,True),(119,True),(120,True),(121,False),(-1,False),(None,False),('60',False),(True,False),(1.5,False),(60.0,True)]:
            with self.subTest(eta=eta): self.assertEqual(accepted(dict(BASE,timeToStation=eta)),want)
    def test_calendar(self):
        for t,want in [('2024-02-29T00:00:00Z',True),('2000-02-29T00:00:00Z',True),('1900-02-29T00:00:00Z',False),('2026-02-29T00:00:00Z',False),('2026-04-31T00:00:00Z',False),('2026-01-01T24:00:00Z',False),('2026-01-01T00:00:60Z',False),('0000-01-01T00:00:00Z',False),('2026-01-01T00:00:00.123456789Z',True),('2026-01-01T00:00:00.1234567890Z',False),('2026-01-01T00:00:00+00:00',False),('2026-01-01T00:00:00Z\n',False)]:
            with self.subTest(timestamp=t): self.assertEqual(accepted(dict(BASE,timestamp=t)),want)
    def test_fields(self):
        for key in BASE:
            row=dict(BASE);del row[key];self.assertFalse(accepted(row))
        for value in ['', ' \t\n', 5, None]: self.assertFalse(accepted(dict(BASE,stationName=value)))
        self.assertFalse(accepted(dict(BASE,lineName='Central')));self.assertTrue(accepted(dict(BASE,lineName='victoria')))
    def test_snapshot(self):
        rows=json.loads(pathlib.Path('fallback/tfl-observed-excerpt.json').read_text());o=summarize(rows)
        self.assertEqual((o['total'],o['kept'],o['dropped']),(3,1,2));self.assertEqual(o['lines'][0]['avg_imminent_eta_seconds'],'3.00')
        self.assertEqual(summarize(rows+rows)['kept'],2);self.assertEqual(summarize([])['kept'],0)
    def test_schema_agreement(self):
        import jsonschema
        validator=jsonschema.Draft7Validator(SCHEMA)
        rows=[BASE, None, [], dict(BASE,timeToStation=1.5),dict(BASE,timeToStation=60.0),dict(BASE,timeToStation='60'),dict(BASE,timeToStation=121),dict(BASE,timestamp='2026-02-29T00:00:00Z'),dict(BASE,stationName=' \t'),dict(BASE,lineName='Central')]
        for r in rows: self.assertEqual(validator.is_valid(r),valid_record(r))
if __name__=='__main__': unittest.main(verbosity=2)
