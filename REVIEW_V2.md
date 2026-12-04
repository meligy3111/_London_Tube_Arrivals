# V2 revision record

Scope: original assignment pp. 1–3, 10. Victoria line, TfL endpoint, poll 30 seconds, 120-second threshold, same Kafka topic and all three required systems retained. No generated source.

| V1 issue | V2 change | Verification |
|---|---|---|
| acks=1 with default transactions=true | Explicit transactions=false; rollback on failure | Official NiFi 1.28 documentation; runtime pending |
| timestamp shape only, type coercion | Inline ValidateJson shared JSON Schema; strict Gregorian pattern, required fields, numeric whole seconds | Local JSON Schema/Python tests passed; NiFi runtime pending |
| Excess fields | Jolt Shift, four fields only, compact JSON | Configuration reviewed; runtime pending |
| Ambiguous counts and mean | imminent_predictions and avg_imminent_eta_seconds; Victoria normalized, no dedup | Oracle on real excerpt passed; Spark runtime pending |
| Missing topic comparison | compare_kafka.py compares actual JSONL multiset, including duplicate observations | Comparator script locally checked using source-derived projection, not Kafka runtime |
| Missing exported flow | Builder refuses export if VALID status is unconfirmed; actual export remains lab task | Runtime pending |
| Missing full fallback | Capture exact bytes plus SHA-256; full download attempted but DNS blocked | Full fallback not included |
| Missing test evidence | ACCEPTANCE.md with gates and objective criteria; five local unit test groups executed | Local checks passed, six pipeline tests pending |
| Missing official cover sheet | Placeholder only; use instructor's original form and actual team details | Pending |

The average is conditional on accepted imminent predictions, not all arrivals or actual passenger waiting times. A 2-minute window and 2-minute watermark are chosen by the team; the assignment does not prescribe their durations. Java 21 and NiFi 1.28.1 compatibility must be confirmed in course environment. No full-system execution or official mark is claimed.
