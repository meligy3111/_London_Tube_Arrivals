# Project 19 V2 — acceptance gate (lab sign-off)

Do not mark any runtime gate PASS until you actually execute it and save the evidence. Run source smoke test for 10 minutes per assignment, using only the 30-second polling interval. No generated arrivals. Use a complete original response captured from TfL. The included source excerpt supports only a small filter/oracle check. Before switching input sources, stop the active one and drain all queues. All dates in output are UTC.

| Gate | Objective acceptance criteria | Evidence | Current status |
|---|---|---|---|
| G0 Environment | NiFi 1.28.1, Java 21 per assignment (instructor approval if different), Spark/Scala/connector match, Kafka one local broker, all processors VALID | versions.txt, valid-canvas.png, controller-services.png | NOT RUN |
| G1 Source | Live response queue has a JSON array; provenance proves HTTP source, 30-second schedule; at least one nonempty response during 10-minute smoke test | 01-source.png, source-provenance.png, original API response + SHA256 | NOT RUN |
| G2 Filter | Feed one genuine saved response through GetFile with live stopped; split count T equals KEPT K + DROPPED D after queues drain; zero errors; T,K,D match oracle. Excerpt first: 3/1/2. Full snapshot next | 02-filter.png, expected-full.txt, counts.txt | NOT RUN (offline excerpt oracle only) |
| G3 Kafka | Empty isolated topic, 1 partition/replica; end offset delta equals K; every message one object with 4 fields; compare_kafka PASS (multiset, not set) | 03-kafka.png, kafka-values.jsonl, kafka-comparison.txt, offsets.txt | NOT RUN |
| G4 E2E | Single full snapshot replay; fresh V2 checkpoints, earliest; Spark station table matches all expected window/station counts; line table matches conditional mean and count to two decimals; no errors; do not confuse sample output with actual console | 04-spark-station.png, 04-spark-line.png, console.txt, expected-full.txt | NOT RUN |
| G5 Restart | Preserve Kafka storage and both V2 checkpoints, record query progress and Kafka end offsets before stop; restart NiFi and Spark, demonstrate new records processed; offsets resume, document any repeated observations or sink reprints | 05-restart-before.png, 05-restart-after.png, restart-notes.txt | NOT RUN |
| G6 Backpressure | On SplitJson->ValidateJson queue temporarily set object limit=2, stop ValidateJson, feed genuine source >2 records, capture queue red and upstream scheduling pause. A single split batch may overshoot. Restore threshold and verify queue drains | 06-backpressure.png, 06-drained.png | NOT RUN |
| G7 Submission | Download actual flow from NiFi, verify import on a stopped group if possible; include all actual evidence, presentation with real demo results, instructor's completed official cover sheet | tube19-v2-flow.json, presentation.pptx, official-cover-sheet | NOT RUN |

## Evidence record
For each gate record: date/time UTC, operator, software versions, input file SHA-256 if applicable, expected result, actual result, PASS/FAIL, evidence filenames, fix/retest notes. In an isolated test compare Kafka earliest and end offsets with `kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic tube-arrivals --time -2` and `--time -1` (use Kafka 3.9 scripts). Start Spark only after Kafka test. Use `tee` to capture actual console: `bash commands.sh 2>&1 | tee evidence/console.txt`.

## Grading crosswalk
4 ingestion/filter: G1+G2; 3 publish: G3; 3 process: G4; 2 testing: G1–G6; 3 running/presentation: G0+G4+G7 and live or recorded demo; 5 individual questions: oral evaluation only. No submark weights are assigned by the original file. No predicted grade is a guarantee.

## Runtime notes
Actual API capture was blocked by DNS in the authoring environment; `capture_fallback.py` downloads exact original bytes on the lab machine. No actual exported NiFi flow is included; `build_nifi.py` creates the group and asks NiFi to export its definition, but must be executed with VALID processors. Preserve V1 checkpoints separately; use a fresh V2 parent checkpoint, then preserve it for the restart test. Source timeout/error is not a filtered train record. Do not manually edit the raw capture to make a test pass.
