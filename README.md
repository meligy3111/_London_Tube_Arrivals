# Project 19 — London Tube Arrivals | V2 — corrected release
Powered by TfL Open Data | Real-Time Data Pipeline Projects

## 1. Design and grading alignment
The assignment (pages 1–3 and 10) requires live public data, NiFi filtering, one JSON object per Kafka message, Spark Structured Streaming with an explicit schema and windowed aggregation, a saved genuine API response, six tests, a presentation and individual questions. This package uses Victoria line, 30-second polling, ETA 0–120 seconds inclusive, and additionally checks the station is not empty, the line is Victoria, and timestamp is a real UTC calendar date (including leap years), with 0–9 fractional digits. Negative ETA is invalid, rather than an imminent arrival. No DetectDuplicate: every poll is a new observation. Counts refer to arrival predictions, not unique trains or actual passengers. Average ETA refers only to accepted (imminent) records; actual waiting time is not measured. Jolt projects only the four required fields before Kafka, omitting unneeded source fields and train IDs. Attribution appears in console and presentation.

## 2. Environment (Linux/WSL2, one host)
- Install the assignment's Apache NiFi 1.28.1 and JDK 21 with JAVA_HOME; Spark 4.0.0 (Scala 2.13, Python 3.9+), Kafka 3.9.0 binary (Scala 2.13). Spark 4 supports Java 21. NiFi 1.x official documentation lists Java 8/11 support; the course requires Java 21, so first test that exact setup using your course installation instructions. If incompatible, ask the instructor before running NiFi under a separate Java 11 runtime; keep Spark on 21. Do not expose the obsolete lab NiFi version publicly. All run on localhost, no paid services.
- For Windows use WSL2 and keep all three tools inside the same WSL distribution, or ensure brokers' advertised address is reachable from both NiFi and Spark. Avoid mixed localhost assumptions.
- Download: https://archive.apache.org/dist/nifi/1.28.1/ ; https://archive.apache.org/dist/kafka/3.9.0/ ; https://archive.apache.org/dist/spark/spark-4.0.0/ . Extract and add bin folders to PATH or use absolute paths. Run below from Bash; set paths to your own installation folders.
- Check `java -version`, `python3 --version`, `spark-submit --version`. Use Spark connector exactly matching installed Spark/Scala. First package resolution needs Internet; cache it before offline demo.

## 3. Kafka setup
In Kafka directory, initialize once only:
```bash
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t "$KAFKA_CLUSTER_ID" -c config/kraft/server.properties
bin/kafka-server-start.sh config/kraft/server.properties
```
For a persistent restart, do NOT format again. Use the default local combined broker/controller with advertised PLAINTEXT localhost:9092. In a second terminal:
```bash
bin/kafka-topics.sh --create --if-not-exists --topic tube-arrivals --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --describe --topic tube-arrivals --bootstrap-server localhost:9092
bin/kafka-console-consumer.sh --topic tube-arrivals --bootstrap-server localhost:9092 --from-beginning
```
See `commands.sh` for Spark. Start the consumer before starting Spark to verify individual JSON objects (not JSON arrays).

## 4. NiFi installation, automatic canvas construction and export
Start `bin/nifi.sh start` and open https://localhost:8443/nifi . Default generated single-user credentials are in logs/nifi-app.log; use your own credentials. For a local HTTPS installation with self-signed certificate, obtain a short-lived token (do not share it or put it in screenshots):
```bash
read -r -p 'NiFi username: ' NIFI_USER
read -r -s -p 'NiFi password: ' NIFI_PASS; echo
export NIFI_TOKEN=$(curl -kfsS -X POST https://localhost:8443/nifi-api/access/token --data-urlencode "username=$NIFI_USER" --data-urlencode "password=$NIFI_PASS")
unset NIFI_PASS
python3 build_nifi.py --api https://localhost:8443/nifi-api --insecure-local
unset NIFI_TOKEN
```
Run from this project folder, on the machine where NiFi runs. `--insecure-local` is solely for self-signed loopback TLS; with a trusted certificate omit it. For an instructor-configured local HTTP NiFi, use its URL (e.g. `--api http://localhost:8080/nifi-api`), no token if unsecured. The builder creates a new stopped process group, configures processors and queues, requires VALID status for all processors before it requests NiFi's official flow download (`tube19-v2-flow.json`). It has not been executed against a live NiFi instance in the authoring environment; if interrupted, inspect/delete the partial group before retrying rather than starting duplicate groups. Disable the V1 group if present. Never run V1 and V2 sources together. Alternatively create the processors manually following below. Right-click group -> Download flow definition to export after verifying the canvas; do not submit the builder as a substitute for the actual export.

### Manual setup / audit (V2)
| Processor | Configuration | Route |
|---|---|---|
| InvokeHTTP | GET, URL https://api.tfl.gov.uk/Line/victoria/Arrivals, Timer 30 sec, Accept application/json, User-Agent University-TubeArrivals-Project19/1.0 | Response -> SplitJson; Failure/Retry/No Retry -> errors; Original auto-terminate |
| GetFile | Absolute inbox path, Keep Source File=false, File Filter `.*\.json`, 1 sec | success -> SplitJson; STOP in live mode |
| SplitJson | JsonPath Expression `$[*]` | split -> ValidateJson; failure -> errors; original auto-terminate |
| ValidateJson | Schema Access Strategy=JSON Schema Property; JSON Schema Version=Draft 7; paste entire `arrival.schema.json` into JSON Schema | valid -> EvaluateJsonPath; invalid -> DROPPED; failure -> ERRORS |
| EvaluateJsonPath | Destination flowfile-attribute, Return Type scalar; stationName `$.stationName`, lineName `$.lineName`, timeToStation `$.timeToStation`, timestamp `$.timestamp` | matched -> RouteOnAttribute; unmatched/failure -> ERRORS |
| RouteOnAttribute | Routing Strategy Route to Property name; dynamic property `kept` (below) | kept -> JoltTransformJSON; unmatched -> DROPPED |
| JoltTransformJSON | Jolt Transformation DSL=Shift, Jolt Specification below, Pretty Print=false | success -> PublishKafka_2_6; failure -> ERRORS |
| PublishKafka_2_6 | Kafka Brokers localhost:9092; Topic Name tube-arrivals; Security Protocol PLAINTEXT; Delivery Guarantee Single Node (acks=1); **Use Transactions=false**; Failure Strategy=Rollback; Message Demarcator unset | success -> KEPT; failure -> ERRORS |
| LogAttribute (DROPPED, KEPT, ERRORS) | Log payload=false; info/info/error | success auto-terminate |

RouteOnAttribute (paste one line):
```text
${timeToStation:toDecimal():ge(0):and(${timeToStation:toDecimal():le(120)})}
```
Jolt Shift specification:
```json
{"stationName":"stationName","lineName":"lineName","timeToStation":"timeToStation","timestamp":"timestamp"}
```
The JSON Schema checks object shape, required fields, nonblank station, Victoria (ASCII case variants), numeric whole-second ETA >=0, and a real Gregorian UTC date. It permits additional TfL fields; Jolt removes them. The calendar regex handles month lengths and century leap years independently of optional JSON Schema format assertion behavior. Whole-second JSON numbers such as 60 and 60.0 are mathematically equivalent. A numeric string, bool, null, fractional ETA, wrong line, or invalid date is rejected. Spark's explicit DoubleType accepts numeric JSON variants; a whole-number check and shared patterns defend the downstream stage. Do not publish synthetic unit-test inputs to Kafka. Only real source records flow through the pipeline.

No controller services needed: inline JSON schema, HTTPS GET using JVM trust, and plaintext Kafka. Capture the group's Controller Services tab (empty) and explain. Start ERRORS/DROPPED/KEPT, publisher, Jolt, filter, extract, validator, split; then ONLY InvokeHTTP for live. For offline stop InvokeHTTP and ONLY start GetFile. All queues default 1000 objects/100 MB. For counts take before/after In/Out in the same short test interval with queues drained: SplitJson split output=total predictions, DROPPED In=filter rejects, KEPT In=acknowledged publishes. Check errors and pending queue separately; do not claim reconciliation if either is nonzero. Error counts can include HTTP failures (not records), so classify error provenance first. NiFi counters show a rolling interval, not lifetime. Failed Kafka publish rolls back for retry rather than knowingly discarding a record; ack loss can produce duplicates and a single broker is not fault tolerant.

## 5. Spark
From project folder:
```bash
spark-submit --master 'local[*]' --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 tube_stream.py --checkpoint ./checkpoints/tube19-v2 --offsets earliest
```
Kafka value is cast to string then parsed with an explicit schema. TfL timestamp (UTC, fractional seconds) is converted to timestamp; invalid fields are rejected defensively. Two 2-minute tumbling aggregations: station count and line mean ETA (seconds). Two-minute event-time watermark limits retained state; update mode prints changed aggregates without waiting for final window closure. Each streaming query has its own checkpoint under the same parent directory. V2 changes aggregation/schema; use a fresh V2 checkpoint (not V1 state). Keep that V2 checkpoint for restart testing. `earliest` replays retained messages for a new checkpoint; use `latest` for a new live-only session; stored offsets override either choice on restart. Do not delete checkpoints during restart test. Console sink is for debugging and does not guarantee transactional exactly-once output; duplicates from retries/replays can occur, while repeated live snapshots are intentionally retained.

## 6. Actual fallback and deterministic test
First check API in browser; if empty, repeat during London operating hours. Save full live response bytes on an internet-connected computer:
```bash
python3 capture_fallback.py
python3 verify_snapshot.py fallback/victoria-arrivals.json
```
This capture script only downloads the real API response, not a data generator. You can instead save the browser JSON response or use InvokeHTTP -> PutFile. Keep the original file untouched. `fallback/tfl-observed-excerpt.json` is a verified projection of three actual source records, not a complete raw response. `evidence/offline_oracle.txt` is the actual result of local Python calculation for that excerpt, not Spark output. It predicts 3 input, 1 kept, 2 dropped, Seven Sisters count 1, Victoria mean 3.00 s, UTC window 13:22–13:24 on 2026-11-29.
For isolated E2E tests before live polling, use an empty topic (new lab broker or delete/recreate the topic only in your disposable lab) and a fresh checkpoint. Use a single saved snapshot and do not introduce out-of-order older windows; for multiple event-time snapshots the simple oracle does not model watermark eviction. Stop InvokeHTTP. Copy exactly one saved file into inbox, start GetFile once, then stop it after consumption. Kafka console consumer must show exactly K messages. Save one JSON object per line and compare all four fields with multiplicity, using `python3 compare_kafka.py fallback/victoria-arrivals.json evidence/kafka-values.jsonl`. For example, use `bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tube-arrivals --from-beginning --max-messages K > evidence/kafka-values.jsonl` (replace K with actual expected count, if K > 0; verify topic end offset separately to detect extras). Compare offsets to ensure topic contains exactly K before capping consumer output. Run Spark from earliest with a fresh checkpoint, compare BOTH tables to oracle. Never mix historical fallback with a live checkpoint; watermark may discard old events. The fallback must traverse NiFi -> Kafka -> Spark, never bypass Kafka. Archive inbox source in fallback folder; GetFile deletes only the copied file.

## 7. Evidence checklist (all six tests, not yet live-executed)
| Test | Procedure and pass criterion | Save |
|---|---|---|
| Source | Start InvokeHTTP alone with SplitJson stopped briefly; Response queue >0, provenance RECEIVE/FETCH and valid JSON array. Resume SplitJson. | 01-source.png |
| Filter | Fresh test with saved excerpt through GetFile; stop live. Expect 1 kept, 2 dropped, no errors. Repeat with complete capture and oracle. | 02-filter.png |
| Kafka | In isolated topic use console consumer from beginning; actual messages exactly equal KEPT, each one JSON object with fields. | 03-kafka.png |
| End-to-end | Use complete saved capture once with isolated topic/checkpoint; compare each window, station and line mean to oracle. | 04-spark.png / recording |
| Restart | During live test stop NiFi and Spark, restart both with same checkpoint paths and broker storage, compare offsets/progress and outputs, explain duplicates and console reprints. | 05-restart-before.png and after.png |
| Backpressure | Temporarily set SplitJson -> ValidateJson queue threshold to 2 objects, stop ValidateJson, start source (or saved response with >2 records). Queue fills/threshold turns red; upstream scheduling pauses when full (one split batch can exceed threshold). Resume and restore threshold. | 06-backpressure.png |

## 8. V2 local checks and acceptance gate
Run `python3 -m py_compile *.py`, `bash -n commands.sh`, and `python3 test_contract.py`. The latter uses Python `jsonschema` (install from PyPI if absent: `python3 -m pip install jsonschema` in a virtual environment). These synthetic boundary assertions are isolated unit checks, not a source or a data generator script. Five groups passed in the authoring environment, recorded in `evidence/contract-tests.txt`; no NiFi/Kafka/Spark runtime was available. See `ACCEPTANCE.md` for objective pass/fail gates and evidence filenames. Full response capture and all runtime acceptance tests must be performed on the lab machine. Do not award yourself a pass for an unexecuted test.

## 9. Submission and questions
Hand in actual `tube19-v2-flow.json` from NiFi and canvas/services screenshots; Kafka command/topic evidence; `tube_stream.py`, command with package, console screenshots/demo; all six tests, `presentation.pptx`, and official Selected Topics cover sheet with team ID and all names. Official cover sheet not supplied, so fill the instructor's form; `cover_sheet.txt` is a placeholder only. No fake screenshot or full execution claims. Project score not guaranteed.

Viva practice: Why Kafka? decouples ingestion and consumption. Why NiFi filter? reduces unnecessary Kafka traffic. Why 120s and extra rule? useful immediate ETA and validity. Why no dedup? fresh snapshots are distinct observations. Why watermark? bounds state and handles delayed event times. Why update mode? visible intermediate counts. Why separate checkpoints? each query has its own offsets/state. Why fallback? demo during outage without inventing data. Is average actual passenger wait? no, conditional average of imminent predictions. How to prove backpressure? stop downstream and observe queue threshold / upstream suppression.

References: Assignment pp. 1–3, 10; https://api.tfl.gov.uk/Line/victoria/Arrivals ; https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-standard-nar/1.28.0/org.apache.nifi.processors.standard.ValidateJson/ ; https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.28.0/org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6/ ; https://nifi.apache.org/docs/nifi-docs/rest-api/ ; https://nifi.apache.org/docs/nifi-docs/html/administration-guide ; https://spark.apache.org/docs/4.0.0/ ; https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-kafka-integration.html .
