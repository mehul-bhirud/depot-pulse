# Condense and Kafka setup

Use the private team workspace and the event Kafka settings from onboarding. The values below refer to this project. Match the actual broker listener, security protocol and team prefix supplied by the organizers.

## 1. Give the board a reachable HTTPS URL

- Push the contents of the `cooling-inspection` folder to the GitHub repository used for import so `Dockerfile` and `package-lock.json` are at its root.
- Deploy that Dockerfile as a web service on your chosen host with public HTTPS and a persistent disk writable by the container user. Set `COMPONENT=web`, `WEB_HOST=0.0.0.0`, the host’s assigned `PORT` (3000 if configurable), `DATABASE_PATH` to a path on the mounted disk, and distinct long random `APP_TOKEN` and `SINK_TOKEN` values. A valid public check is `https://your-board/health`. The board uses HTTP Basic over HTTPS, with any username and the `APP_TOKEN` password. Keep tokens in the relevant secret configuration. Display names are attribution for the simulated workflow.
- Set the sink destination to `https://your-board/api/events`. Provide `SINK_TOKEN` only to the web service and the Condense output connector. If using a Linux bind mount, the image runs as the standard Node image user, UID 1000.

## 2. Set up the assigned Kafka connection

1. In the Kafka manager supplied for your team, open **Monitoring → My Kafka access** and copy the exact prefix in the **Resource** column, including its final separator. Create the three topics below under that prefix. Keep the event’s partition, replication and retention settings. The app uses partition 0 for its ordered stream on one- or two-partition topics. Retain the broker endpoint and security settings from the organizer.
2. Ensure the team broker principal can describe and write the topics used by each producer, read the appropriate topics for each consumer, and join and commit in the two consumer groups below. The transform reads partition 0’s end offset on the raw topic when it starts. Topic Describe access on the raw topic allows that check. Use the assigned permissions and get help from the event workspace administrators if the controls are restricted. Kafka consumer applications create their groups by joining.
3. If your workspace uses the Broker Registry, open **Settings → Manage → Broker Registry** and add or select the event Kafka connection. The deployment also needs its runtime environment variables. Verify the bootstrap address and credentials in the workspace before deploying. [Broker Registry](https://docs.condense.io/condense/v3.0.0/broker-registry/overview) · [Kafka ACLs](https://docs.condense.io/condense/v3.0.0/security-and-compliance/access-control-list)

| Resource | Name after your prefix |
| --- | --- |
| Raw topic | `cooling-raw` |
| Inspection topic | `cooling-inspection` |
| Warning topic | `cooling-warning` |
| Transform group | `cooling-transform` |
| Sink group | `cooling-sink` |

Apply the prefix to **topics and group IDs**. For a prefix ending in an underscore, keep that underscore immediately before the name in the table. Use the same exact topic names in runtime variables and in the Condense canvas bindings.

## 3. Import, publish and deploy

Create Git-backed applications in your team workspace, using the same repository. Build the Docker image and publish each as its appropriate category. A workspace Admin or Maintainer can publish and deploy under the v3 role model. The target deployment runtime must use the repository-root Dockerfile and set `COMPONENT` for the chosen role. Keep exactly **one active replica** of each pipeline role. [Custom app lifecycle](https://docs.condense.io/condense/v3.0.0/custom-application/write-code-in-the-browser-ide) · [Building a pipeline](https://docs.condense.io/overview/build-your-first-pipeline)

In the browser draft, use **Add Variables** to declare all keys for the role before publishing. The deploy form lists the variables carried by the published version. If it shows only **Title**, return to the draft, add the missing keys, and publish a new version through **Update Existing**. Enter actual credentials in the deployment form and select secret or masked fields for passwords if offered.

In the Configure sandbox, enter a plain Docker image name such as `try-except-depot-pulse-sink` and enter an unused version in the separate **Version** field. Condense builds from the root `Dockerfile` and pushes to the event registry. Use distinct image names for the sink, transform, and input. **Update Existing** keeps the published application's image name. To correct an image name, open the current draft, choose **Publish Application → Create New**, and give the replacement a unique published application name such as `depot-pulse-sink-configure`. Wait for **Build Complete**, then deploy from the new application's published card. Verify the replacement and stop any superseded instance before starting the input.

Set these shared Kafka variables on all three roles.

| Runtime key | Value |
| --- | --- |
| `KAFKA_BROKERS` | Assigned bootstrap `host:port`. Comma-separate multiple addresses. |
| `KAFKA_SSL` | `true` for a TLS listener or `false` for the specific plaintext event listener if assigned |
| `KAFKA_MECHANISM` | Assigned SASL mechanism in lowercase, such as `scram-sha-512`. Omit for an unauthenticated local development broker. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Assigned credentials, in the deployment’s secret configuration |

| Deployment order | Category and topic bindings | Additional runtime variables |
| --- | --- | --- |
| **1. Sink** | Custom **Output Connector**, consumes inspection and warning | `COMPONENT=sink`, `INSPECTION_TOPIC`, `WARNING_TOPIC`, `SINK_GROUP`, `APP_INGEST_URL`, `SINK_TOKEN` |
| **2. Transform** | Custom **Transform**, consumes raw and publishes inspection and warning | `COMPONENT=transform`, `RAW_TOPIC`, `INSPECTION_TOPIC`, `WARNING_TOPIC`, `TRANSFORM_GROUP` |
| **3. Input** | Custom **Input Connector**, publishes raw | `COMPONENT=input`, `RAW_TOPIC`. Defaults to real-time pacing. Restart this deployment to start a new run. |

If the sink deployment form accepts only one input, deploy the same sink image twice. Set `SINK_TOPICS` to one topic per deployment and use distinct prefixed `SINK_GROUP` values. If your transform deployment form supports only one output topic, set both output variables to the same decision topic and bind the same name in the transform and sink. The transform still emits distinct inspection and warning event records. Use one matching configuration for the whole run.

## 4. Verify the first record end to end

1. Wait for the sink and transform logs to report that their consumer groups joined. Then start the input. For a short connectivity check only, deploy it with `DURATION_SECONDS=15` and confirm the roster and progressing clocks reach the board. Remove that setting and restart the input for the full demonstration.
2. Check the connected canvas. Use the topic subscribe/test view to capture an original event with its run ID and raw offset, then find the same run ID and raw provenance in the corresponding derived output and the app. Use a distinct prefixed group for dashboard inspection if requested. Do not publish ad hoc data to the derived topics. Wait 130 source seconds for C11 and A17 and 160 source seconds for the B04 warning. An end marker finishes the replay.
3. If the board has no fresh run, check whether the raw topic receives records, whether the transform has joined and published, and whether the sink logs show a successful connection, authentication failure, or destination rejection. The transform begins at the raw topic’s end offset observed at startup and needs a new source start after joining. A restart of the transform requires restarting the input afterward.
4. If Condense outbound HTTPS is unavailable, run the same sink from the application’s host only if the organizer allows external broker access and the assigned endpoint is reachable from that host. In that setup the Condense transform still creates and routes the decisions. If neither network path works, ask the organizer for a supported route.

### Capture evidence for review

Start `npm run verify:live` from the project folder with `BOARD_URL`, `APP_TOKEN` and `VERIFY_RAW_TOPIC` set locally. Start the input after the verifier prints its fresh-run prompt. Keep `SCENARIO=handover` and real pacing for this verification. The report identifies the run and the closing and warning offsets to inspect in Condense. In the board, open **Decision trace** for C11 and capture the raw closing record and derived topic position. The **Pipeline delivery** section shows that both outputs reached the same run. Keep the two event-time claims separate from the measured wall-clock transport time.

Private-workspace role assignments, broker listener access, quotas and public HTTPS egress must be confirmed in the actual event workspace. The local integration test exercises Apache Kafka and the application but uses a loopback broker.

## 5. Upgrade the running Condense deployment

The departure revision uses the existing Kafka topics, topic permissions, and consumer groups. The existing Sink forwards the updated inspection snapshot to the upgraded board. Publish and deploy the Input and Transform revisions after the HTTPS board and its data store have been upgraded.

1. **Kafka Manager → Topics.** Confirm the existing team raw, inspection, and warning topics are present. For the `try-except_` workspace prefix these are `try-except_cooling-raw`, `try-except_cooling-inspection`, and `try-except_cooling-warning`. Keep the working broker connection and partition configuration. The upgrade continues to use partition 0.
2. **Condense → Applications.** Open the source drafts for `depot-pulse-transform-configure` and `depot-pulse-input-configure`. Sync the cloned repository to the release commit and confirm the root `Dockerfile` is present. For a clean draft on main, use `git pull --ff-only origin main` and check `git rev-parse HEAD` against the release SHA.
3. **Publish versions.** Select **Publish Application → Update Existing** for each app. Retain the bare event registry names `try-except-depot-pulse-transform` and `try-except-depot-pulse-input`. Publish both at `1.0.7` if unused, or the next unused version. In the Input draft, ensure `SCENARIO` is declared as a string and `DURATION_SECONDS` can be set to `180`. Wait for **Build Complete** for both apps.
4. **Switch Transform first.** Let any active Input run finish or stop it in the pipeline, and keep the Sink running. Switch the existing Transform instance to the new version. Keep `COMPONENT=transform`, the working Kafka credentials, the existing three topic names and `TRANSFORM_GROUP=try-except_cooling-transform`. If a replacement deployment is required, stop the superseded instance before starting its replacement. In **Kafka Manager → Consumer groups**, refresh and check one active member each in `try-except_cooling-transform` and `try-except_cooling-sink`.
5. **Start the verifier, then start Input.** Use the real-time pacing default, `COMPONENT=input`, `RAW_TOPIC=try-except_cooling-raw`, `SCENARIO=reschedule`, and `DURATION_SECONDS=180`. Start only one Input instance or restart the upgraded Input if it is already deployed. The fresh-run verifier needs to see the period before the revision, so start it before starting the Input.
6. **Verify the result.** At 130 source seconds C11 is first. At 145 seconds the simulated dispatch revision makes A17 first. The stale revision at 150 leaves the updated departure in place. At 160 seconds B04 appears in **Overtemperature handoffs**. Wait for both lanes to finish. To demonstrate the reorder, leave both inspections unclaimed until A17 moves first.
7. **Capture the Kafka evidence.** On the board select A17 and read the **Raw schedule record** and **Derived update** offsets in **Departure updated**. In **Kafka Manager → Messaging → Batch fetch**, use the existing raw topic, your demo group such as `try-except_demo-trace`, partition 0, the raw revision offset, one message, and **String**. Repeat with the existing inspection topic and the derived update offset. Match the run, asset, accepted revision, and raw position in both views. The original inspection evidence remains in **Decision trace**. Capture Kafka messages before the configured retention window expires.
8. **Record the coverage handoff.** Under **Roster coverage → Coverage follow-ups**, enter your display name, claim E03, and record the outcome you simulated. Use **Download handoff** to capture the inspection evidence, departure revision, reported warning, and operator action. If the upgrade must be rolled back, select the previous Input and Transform versions, confirm the consumer groups, and start a fresh handover run.

For the fresh reschedule verifier set `VERIFY_SCENARIO=reschedule`, `VERIFY_RAW_TOPIC` to the team raw topic, and provide the board origin and credentials in your local environment. Run `npm run verify:live` before starting the input. Leave `VERIFY_SCENARIO` unset for the default `handover` verifier. Place credentials only in the existing secret inputs or local credential file.

## 6. Run the inspection bay forecast

1. **Kafka Manager → Topics.** Verify the team raw, inspection and warning topics from the previous section. Reuse their current permissions, partition 0, and the existing Sink.
2. **Condense → try.except → Applications.** In the Transform and Input source editors, run `git pull --ff-only origin main` and confirm `git rev-parse HEAD` matches your release. Select **Publish Application → Update Existing** and keep the existing bare image names and roles. Use version `1.0.8` if available, or the next unused version. Confirm `SCENARIO` is declared on the Input and wait for both builds to finish.
3. **Pipelines.** After the board upgrade and any current Input run has finished, switch to the new Transform with the existing variables. In **Kafka Manager → Consumer groups**, confirm one active member in each team transform and sink group. In the repo, use the board origin, board credential and team raw topic with `VERIFY_SCENARIO=bay-conflict` and start `npm run verify:live`.
4. **Input.** After the verifier begins waiting for a fresh run, deploy one instance with its previous Kafka settings, `COMPONENT=input`, `SCENARIO=bay-conflict`, `DURATION_SECONDS=180`, and the real-time `PACE_MS=1000` default. The board shows both inspections fitting at source second 130, a conflict at 145, and both fitting again after another staffed bay arrives at 170. B04’s independent warning arrives at 160. The run finishes at 190.
5. **Board.** Replay **Departure revised** at +2m 25s. Both orders use the revised departures and the same one staffed bay. Show C11 25 seconds late in the current order and A17 1m 25s late in the original order. Enter your display name, record a coordinator response and reason, then switch to **Staffed bays updated** at +2m 50s. Use **Copy run link** to preserve the selected replay and **Download handoff** to export the forecasts and response.
6. **Kafka Manager → Messaging → Batch fetch.** Open **Forecast records** on the +2m 50s replay. Fetch the **Staffed bay update** offset from the raw topic, then the **Derived forecast** offset from the inspection topic. Use your team demo group such as `try-except_demo-trace`, partition 0, one message, and **String**. Match the run, capacity revision and the raw position recorded in `payload.bayPlan.capacity.raw`. The separate **Source clock** receipt identifies the clock at which Condense emitted the forecast. Capture the messages within retention.

To roll back, switch the Input to the last known good version and scenario, switch the Transform to its prior version, confirm both consumer groups, and start one fresh Input run. Stored forecast checkpoints and human responses remain in the board database.

### Rehearse telemetry recovery

With the upgraded apps running, start a separate Input run with `SCENARIO=coverage-recovery` and the same topics, duration, and real-time pacing. Under **Roster coverage → Coverage follow-ups**, claim E03 between source seconds 30 and 60. At source second 65 the board displays **Telemetry returned** and keeps the assigned follow-up open. At 190 the roster shows the new running evidence evaluation. After reviewing the feed, choose **Telemetry return verified** and **Close follow-up**, then **Download handoff** to get E03’s first and confirming Kafka reading offsets. The follow-up records the operator’s actual response. The two offsets describe the feed recovery.

## 7. Deploy and verify the switch handoff and yard view

1. Update the HTTPS board to this revision using its existing SQLite database and credentials. Open a finished run. It should show the depot schematic and, on runs with forecast checkpoints, the staffing controls. Historical runs can only display events that their transform emitted.
2. In **Kafka → Topics**, confirm `try-except_cooling-raw`, `try-except_cooling-inspection` and `try-except_cooling-warning`. The new switch events share the warning topic. Leave all three topics in place.
3. In **Condense → Applications**, sync the Input and Transform source drafts to the same release commit. Check `git rev-parse HEAD` in each editor. Use **Publish Application → Update Existing**, keep their bare registry names, and publish the next unused version for each (e.g. `1.0.9` after `1.0.8`). Wait for **Build Complete**. The existing Sink forwards both switch transitions.
4. In **Pipelines**, wait for any active simulation to finish, then update the existing Transform to the new version with its saved environment. In **Kafka → Consumer groups**, verify one active transform consumer and one active sink consumer.
5. In a local shell with the board’s existing read credentials, set `BOARD_URL` to its origin, `VERIFY_RAW_TOPIC=try-except_cooling-raw` and `VERIFY_SCENARIO=bay-conflict`. Start `npm run verify:live`. When the verifier reports a baseline, update/start one Input instance with `SCENARIO=bay-conflict`, `DURATION_SECONDS=180` and `PACE_MS=1000`.
6. Watch D09 on the yard view. Its first low at +1:12 and normal at +1:52 should appear in **Low coolant switch handoffs**. B04’s P0217 arrives separately at +2:40. Expand **Switch records** and read the exact raw and warning topic positions. In **Kafka → Messaging → Batch fetch**, use a dedicated demo group, the displayed partition and offset, **1** message, and **String**. Match the truck, run and switch state. Offsets change with each replay.
7. On the **Departure revised** checkpoint, compare the two staffing assumptions at a +4:00 bay opening. Select **Follow latest** to see the +2:50 recorded capacity change. At +3:10 verify that both delivery lanes finished. Use `VERIFY_SCENARIO=bay-conflict-legacy` when checking archived bay runs from the earlier release.
