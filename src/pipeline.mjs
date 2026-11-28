import { randomUUID } from 'node:crypto';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import KafkaJS from 'kafkajs';
import { scenario } from './scenario.mjs';
import { createTransform } from './transform.mjs';

const { Kafka, logLevel } = KafkaJS;
const DATA_PARTITION = 0;

function required(env, name) {
  if (!env[name]?.trim()) throw new Error(`${name} is required`);
  return env[name].trim();
}

function connectKafka(env, role) {
  const brokers = required(env, 'KAFKA_BROKERS').split(',').map(value => value.trim()).filter(Boolean);
  if (!brokers.length) throw new Error('KAFKA_BROKERS needs at least one endpoint');
  const mechanism = env.KAFKA_MECHANISM ?? '';
  if (mechanism && !['plain', 'scram-sha-256', 'scram-sha-512'].includes(mechanism)) {
    throw new Error('Unsupported KAFKA_MECHANISM');
  }
  if (env.KAFKA_SSL !== undefined && !['true', 'false'].includes(env.KAFKA_SSL)) {
    throw new Error('KAFKA_SSL must be true or false');
  }
  const sasl = mechanism ? { mechanism, username: required(env, 'KAFKA_USERNAME'),
    password: required(env, 'KAFKA_PASSWORD') } : undefined;
  return new Kafka({
    brokers, sasl, ssl: env.KAFKA_SSL === 'true',
    clientId: env.KAFKA_CLIENT_ID || `cooling-${role}`,
    logLevel: logLevel.WARN,
    retry: { retries: 4, restartOnFailure: async () => false },
  });
}

async function input(kafka, env, signal) {
  const topic = required(env, 'RAW_TOPIC');
  const pace = Number(env.PACE_MS ?? 1000);
  const durationSeconds = Number(env.DURATION_SECONDS ?? 180);
  const variant = env.SCENARIO ?? 'handover';
  if (!Number.isInteger(pace) || pace < 0 || pace > 1000 || !Number.isInteger(durationSeconds)
    || durationSeconds < 5 || durationSeconds > 1180) throw new Error('Invalid source pace or duration');
  if (!['handover', 'coverage-check'].includes(variant)) throw new Error('SCENARIO must be handover or coverage-check');
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  try {
    const startAt = Date.now();
    const runId = randomUUID();
    const events = scenario({ runId, startAt, durationSeconds, variant });
    console.log(`Starting simulation ${runId}`);
    for (let cursor = 0; cursor < events.length && !signal.aborted;) {
      const at = events[cursor].at;
      const wait = startAt + (at - startAt) * (pace / 1000) - Date.now();
      if (wait > 0) await delay(wait, undefined, { signal });
      const messages = [];
      while (events[cursor]?.at === at) {
        const event = events[cursor++];
        messages.push({ partition: DATA_PARTITION, key: event.assetId ?? runId, value: JSON.stringify(event) });
      }
      await producer.send({ topic, acks: -1, messages });
    }
    console.log(`Finished simulation ${runId}`);
  } finally {
    await producer.disconnect();
  }
  if (env.INPUT_ONCE !== 'true' && !signal.aborted) {
    // Keep the deployment idle after END; a restart explicitly starts a new run.
    while (!signal.aborted) await delay(60_000, undefined, { signal });
  }
}

function derivedTopics(env) {
  return { inspection: required(env, 'INSPECTION_TOPIC'), warning: required(env, 'WARNING_TOPIC') };
}

async function consume(kafka, groupId, topics, signal, handle) {
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
  let resolveStop;
  let rejectStop;
  const stopped = new Promise((resolve, reject) => { resolveStop = resolve; rejectStop = reject; });
  // Attach a handler immediately; a rebalance or fetch error can arrive during startup.
  stopped.catch(() => {});
  consumer.on(consumer.events.GROUP_JOIN, () => console.log(`Kafka consumer joined ${groupId}`));
  consumer.on(consumer.events.CRASH, ({ payload }) => rejectStop(payload.error));
  signal.addEventListener('abort', resolveStop, { once: true });
  try {
    await consumer.connect();
    await consumer.subscribe({ topics: [...new Set(topics)], fromBeginning: true });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        if (signal.aborted) return;
        try {
          // The event broker can provision extra partitions. Every Depot Pulse
          // event uses partition 0 so telemetry and clock pulses stay ordered.
          if (partition === DATA_PARTITION) {
            const raw = { topic, partition, offset: message.offset };
            const kafkaTimestamp = Number(message.timestamp);
            if (message.timestamp != null && Number.isSafeInteger(kafkaTimestamp)
              && kafkaTimestamp >= 0 && kafkaTimestamp <= 8_640_000_000_000_000) {
              raw.kafkaTimestamp = kafkaTimestamp;
            }
            let event;
            try {
              event = JSON.parse(message.value?.toString() ?? 'null');
            } catch {
              console.warn(`Ignoring invalid JSON at ${topic}/${partition}/${message.offset}`);
            }
            if (event !== undefined) await handle(event, raw, heartbeat);
          }
          await consumer.commitOffsets([{ topic, partition, offset: String(BigInt(message.offset) + 1n) }]);
        } catch (error) {
          rejectStop(error);
          throw error;
        }
      },
    });
    if (!signal.aborted) await stopped;
  } finally {
    signal.removeEventListener('abort', resolveStop);
    await consumer.disconnect();
  }
}

async function transform(kafka, env, signal) {
  const rawTopic = required(env, 'RAW_TOPIC');
  const topics = derivedTopics(env);
  if (Object.values(topics).includes(rawTopic)) throw new Error('Raw topic must differ from both output bindings');
  const group = required(env, 'TRANSFORM_GROUP');
  const detector = createTransform();
  const admin = kafka.admin();
  await admin.connect();
  let firstLiveOffset;
  try {
    const partitions = await admin.fetchTopicOffsets(rawTopic);
    const dataPartition = partitions.find(({ partition }) => partition === DATA_PARTITION);
    if (!dataPartition) throw new Error('Raw topic must expose partition 0');
    firstLiveOffset = BigInt(dataPartition.high);
  } finally {
    await admin.disconnect();
  }
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  try {
    await consume(kafka, group, [rawTopic], signal, async (event, raw) => {
      // Historical START records cannot resume a partly processed run after restart.
      if (BigInt(raw.offset) < firstLiveOffset) return;
      const output = detector.process(event, raw);
      const batch = new Map();
      for (const record of output) {
        const topic = topics[record.lane];
        if (!batch.has(topic)) batch.set(topic, []);
        batch.get(topic).push({ partition: DATA_PARTITION, key: record.assetId ?? record.runId, value: JSON.stringify(record) });
      }
      if (batch.size) await producer.sendBatch({
        acks: -1, topicMessages: [...batch].map(([topic, messages]) => ({ topic, messages })),
      });
    });
  } finally {
    await producer.disconnect();
  }
}

async function sendToApp(url, token, event, heartbeat, signal) {
  for (let attempt = 0; ; attempt++) {
    try {
      const response = await fetch(url, {
        method: 'POST', redirect: 'error',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
        body: JSON.stringify(event), signal: AbortSignal.any([signal, AbortSignal.timeout(5000)]),
      });
      await response.body?.cancel();
      if (response.ok) return;
      const error = new Error(`App rejected Kafka delivery with HTTP ${response.status}`);
      if (response.status < 500 && ![408, 429].includes(response.status)) error.permanent = true;
      throw error;
    } catch (error) {
      if (error.permanent || attempt === 2 || signal.aborted) throw error;
      await heartbeat();
      await delay(300 * 2 ** attempt, undefined, { signal });
    }
  }
}

async function sink(kafka, env, signal) {
  const bindings = env.SINK_TOPICS?.trim()
    ? env.SINK_TOPICS.split(',').map(value => value.trim()).filter(Boolean) : Object.values(derivedTopics(env));
  if (!bindings.length) throw new Error('Sink needs a bound topic');
  const url = new URL(required(env, 'APP_INGEST_URL'));
  const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback)) {
    throw new Error('APP_INGEST_URL requires HTTPS outside loopback');
  }
  if (url.username || url.password || url.pathname !== '/api/events') throw new Error('Set APP_INGEST_URL to the /api/events endpoint');
  const token = required(env, 'SINK_TOKEN');
  await consume(kafka, required(env, 'SINK_GROUP'), bindings, signal, (event, output, heartbeat) =>
    event === null ? undefined : sendToApp(url, token, { ...event, output }, heartbeat, signal));
}

export async function runPipeline(role, env = process.env, signal) {
  const tasks = { input, transform, sink };
  if (!Object.hasOwn(tasks, role)) throw new Error('Set COMPONENT to input, transform, sink, or web');
  const controller = new AbortController();
  const terminate = () => controller.abort();
  if (!signal) {
    process.once('SIGTERM', terminate);
    process.once('SIGINT', terminate);
  }
  const stop = signal ?? controller.signal;
  try {
    await tasks[role](connectKafka(env, role), env, stop);
  } catch (error) {
    if (!(stop.aborted && error.name === 'AbortError')) throw error;
  } finally {
    process.removeListener('SIGTERM', terminate);
    process.removeListener('SIGINT', terminate);
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await runPipeline(process.argv[2]);
}
