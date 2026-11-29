# Depot Pulse

A simulated depot dispatch workflow. A Condense transform turns incoming truck telemetry into a departure-ordered inspection queue and a separate P0217 handoff. The board compares qualifying windows, explains roster coverage, records inspection ownership and findings, and exports a timestamped shift handoff. The decision trace ties the window to the raw Kafka record and the record delivered to the board.

| Stage | Placement | Responsibility |
| --- | --- | --- |
| Input | Condense custom input connector | Publishes five-truck roster, observations and clock at live cadence |
| Transform | Condense custom transform | Settles event-time bins, validates coverage, detects declines and routes observed P0217 immediately |
| Output | Condense custom output connector | Delivers derived records to the app over authenticated HTTPS |
| Board | Node 24 web service and SQLite on persistent disk | Renders derived evidence and stores claims, findings and warning acknowledgments |

Original readings → raw Kafka topic → Condense transform → inspection and warning Kafka topics → Condense sink → SQLite board.

### Follow one shift on the board

The yard view follows the scenario’s source clock. Select a truck to see its feed and inspection evidence. Bay assignments come from the latest forecast. The drawing represents the depot workflow. Vehicle coordinates are unavailable in this feed.

In a `bay-conflict` run, D09 reports low coolant at +1:12 and a normal switch reading at +1:52. The board keeps the episode available for acknowledgment and exports both Kafka receipts. At +2:25 dispatch brings A17’s departure forward. Open **Departure revised**, set the second bay to open at +4:00, and compare both jobs waiting with C11 already started at +2:10. The latest workable opening moves from +4:30 to +3:30. In the second case A17 would finish 30 seconds late. The controls explore staffing assumptions locally. The recorded capacity update arrives at +2:50.

### Reproduce the comparisons

| Command | What it measures |
| --- | --- |
| `npm run study:staffing` | Exhaustive two-job reference schedules across 285 combinations of check duration and bay availability. In 113 cases, assuming both trucks were waiting gave an optimistic answer for the C11-underway scenario. |
| `npm run study:signal` | Three detection rules on 900 seeded truck-runs, with counts for alerts, eligible streams and abstentions. Also exercises a matched low-switch and normal-switch pair. |
| `npm run study:shadow` | A logistic model and two baselines on held-out synthetic signals. With 400 generated positive runs and 1,000 controls, the nominal logistic result was 337 detections and 21 false alerts. The deployed rule recorded 332 and 9. Under coarser quantization and correlated noise, the respective results were 234/20 and 228/24. |

The learned model is an offline comparison. Its target is a sustained indicated-level decline. Training and test signals share a simulator, and physical fault labels would require independent maintenance records.

## Run a local preview

Use Node.js 24 or later. Run these commands in this folder.

```powershell
npm ci
npm test
npm run evaluate
npm start
```

In a separate terminal in the same folder run `npm run demo`, then open [localhost:3000](http://127.0.0.1:3000/). The board identifies this accelerated preview as a **local trial**. It uses the production transform and HTTP intake and runs without Kafka. Enter a display name, claim C11, and record a finding. Use a different name in a second browser context to check independent ownership.

`npm test` runs temporal and durable API tests. To include the real client-to-broker integration test, give the test a **disposable local broker that allows creation of test topics**. It will create uniquely named test resources. Do not point it at the event broker.

```powershell
$env:COOLING_TEST_KAFKA = '127.0.0.1:39092'
npm test
```

For the event deployment follow [Condense and Kafka setup](docs/condense.md). The same image runs each role through the `COMPONENT` environment variable.

## Rehearse the four services in Docker

From this folder with Docker Desktop running, start the web board, Kafka, transform and sink. Compose provisions the three private Kafka topics and waits for the two consumer groups before it starts the source.

```powershell
docker compose up -d --build board transform sink
docker compose --profile demo run --rm input
```

Open [the Docker rehearsal board](http://127.0.0.1:3000/) with any username and password `local-board-password`. Use `COOLING_PORT` if port 3000 is occupied. This Compose configuration is for local rehearsal and publishes the board on loopback. It persists SQLite across board restarts. `docker compose down` stops the rehearsal and keeps the data volume.

The input defaults to real cadence. For a short local iteration, add `-e PACE_MS=25` before `input` in the second command. Time shown as the **source clock** still follows the event timestamps. **Kafka to board** uses the recorded Kafka and receipt clocks. The board reports unavailable clock alignment when those timestamps imply negative elapsed time. Use the source clock for the decision timing and verify clock synchronization before quoting transport latency.

To demo data-quality handling, run `docker compose --profile demo run --rm -e PACE_MS=25 -e SCENARIO=coverage-check input`. C11 qualifies despite its missing temperature. A sender step prevents A17 from qualifying, a conflicting B04 observation is flagged, D09’s reported code reaches the warning lane despite switch-only level coverage, and E03 stays silent. The primary demo and live verifier use the default `handover` scenario.

For the departure revision demo, keep the same broker, board, transform, and sink running and start a fresh input with `docker compose --profile demo run --rm -e SCENARIO=reschedule input`. Both inspections qualify at 130 source seconds with C11 first. At 145 seconds the simulated dispatch update moves A17’s departure from minute 10 to minute 6. A17 becomes the next unassigned inspection. The stale update at 150 seconds leaves the new departure in place. B04’s reported P0217 arrives separately at 160 seconds. Use real pacing to see both queue states in the browser.

Use `SCENARIO=bay-conflict` to show the **Inspection bay forecast**. Condense places waiting inspections in departure order and assigns each to the staffed bay that can start it earliest. With one bay and a simulated 150-second check, C11 and A17 both fit at source second 130. At second 145, a dispatch revision puts C11 25 seconds past departure in the current order. The original order under the same conditions puts A17 85 seconds past departure. A second staffed bay becomes available at second 170 and both forecasts fit. The timeline displays projections for waiting checks as of the selected source time.

Use **Follow latest** during the run and the saved checkpoint buttons for replay. **Forecast records** gives the capacity event, source clock and derived Kafka positions. The coordinator can record a named response and reason at the conflict checkpoint. That response is preserved in the replay and shift handoff. The simulator supplies bay availability. The operator’s board entry records what they did about the conflict.

Use the separate `SCENARIO=coverage-recovery` to rehearse a missing-telemetry follow-up. Claim E03 after source second 30 while it is silent. The feed starts sending readings at 60. The transform confirms recovery with three valid forward running readings, spanning at least four seconds with at most six seconds between readings. The +65 checkpoint exposes the +60 and +64 raw records. A claimed follow-up still needs a coordinator outcome. At second 190, four bins support a fresh evaluation of level evidence. These three states answer different operator questions: whether packets arrived, whether coverage supports an evaluation, and whether someone completed the follow-up.

## What the operator sees

The first settled window is at 130 event-seconds. C11 and A17 both show a decline of 1.08 percentage points. C11 leaves first and leads the unassigned list. B04 reports P0217 at 160 event-seconds. That handoff stays separate from the inspection queue. D09 has only a low/normal switch. E03 appears on the roster without any packets. The output and screen carry the run ID and original raw offsets.

The transform requires four adjacent 30-second bins, at least ten distinct running level samples spanning 20 seconds in each, a decline of at least 0.20 percentage points per median step and 1.00 overall. A ten-second observation-time allowance precedes settlement. Temperature is displayed as context. Trend detection requires continuous numeric level, so switch-only fleets have limited coverage. A sender step above two percentage points breaks the eligible history. A late sample cannot rewrite an already settled bin. A reported code goes through immediately.

The prototype stores human action separately from machine projections. It keeps one case of each kind per truck per run. Conditional database writes prevent two owners from claiming the same truck. The prototype uses a shared board password and self-entered display names. A deployment restart requires a new run. After 15 wall-seconds without progressing output the board shows delivery unconfirmed. A run can be preserved for review.

Use **Download handoff** to capture current owners, findings, warnings, and telemetry coverage as text. **Copy run link** opens the same run and selected truck for a reader who has board access. The link carries only the identifiers. In the evidence panel, **Decision trace** shows the closing record, sample offsets, derived record and the recorded wall-time stamps when available.

The departure update shows both scheduled times and the revision’s Kafka records beside the original qualification evidence. The handoff includes the qualifying medians and sample bounds, the inspection and revision receipts, and any coverage follow-ups. For a rostered truck still silent after 30 source seconds, enter a display name and choose **Claim follow-up** under **Roster coverage**. The same owner can record an outcome and close it. Feed and inspection state continue to follow the telemetry and its separate workflow.

## Verify a fresh deployed run

Run `npm run verify:live` with `BOARD_URL` set to the board origin and `APP_TOKEN` set in your environment. After it reports a baseline snapshot, start the real-time input with the default scenario. The verifier waits for both lanes to finish and checks the authored medians, 130/160 event-second decisions, roster coverage and raw offsets. Set `VERIFY_RAW_TOPIC` to your exact team topic to check the binding. To inspect a known run, use `npm run verify:live -- <run-id>`. A board-only check validates the reported records. Use the deployed Condense canvas and subscribe views for separate evidence of where those records were processed.
Set `VERIFY_SCENARIO=reschedule` for the departure change. Start the verifier before the real-time source and leave both cases unclaimed until it has observed C11 first and then A17 first. A known run ID verifies the persisted evidence and reports whether the transition was observed during verification. See the [Condense upgrade steps](docs/condense.md#5-upgrade-the-running-condense-deployment) for the publish order and dashboard checks.

Set `VERIFY_SCENARIO=bay-conflict` for the bay planner. The verifier checks all three stored checkpoints, the comparison at second 145, the raw and derived positions, the independent P0217 warning and both finished delivery lanes. It reports which forecasts it observed while the run was live. See the [bay forecast walkthrough](docs/condense.md#6-run-the-inspection-bay-forecast).

## Reproducibility and limits

The bay demo uses explicit staffed capacity and a fixed 150-second simulated check, with the coordinator’s action captured separately. Its operational grounding is maintenance bay availability and technician capacity. [Volvo service scheduling](https://www.volvotrucks.us/news-and-stories/press-releases/2023/february/volvo-trucks-launches-comprehensive-volvo-blue-service-contract-to-north-american-customers/) · [Transit maintenance staffing study](https://www.nationalacademies.org/publications/21925)

`src/scenario.mjs` owns deterministic synthetic fixtures. `npm run evaluate` compares the rule with earliest departure, reported-code-only and the discarded thermal gate at the same time, including identical observations with different assumed technician findings. The fixture outcomes are examples. The implementation does not diagnose fluid loss or authorize dispatch. Routine fleet checks still apply. The original research inspected the [public Condense simulator](https://github.com/condense-io/condense-data-simulator/blob/182570dbc1ef3cec513bffc227219959038f0799/utils/vehicleHealthAndMaintenance.js). The fixture creates its own observations and imports no simulator code.

The repository uses KafkaJS under its upstream license. AI assistance was used for research, design, source, tests and review. Verify deployment evidence with the team’s running workspace and preserve that evidence with the submitted commit. [Official Configure rules](https://mcp-zeliot-bucket.s3.ap-south-1.amazonaws.com/condense+website/Configure-2026-Official-Rules-v-1.pdf)
