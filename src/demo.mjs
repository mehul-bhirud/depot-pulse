import { setTimeout as delay } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import { scenario } from './scenario.mjs';
import { createTransform } from './transform.mjs';

const url = new URL(process.env.APP_INGEST_URL || 'http://127.0.0.1:3000/api/events');
if (!['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)) throw new Error('Local demo only accepts a loopback URL');
const runId = `local-${randomUUID()}`;
const startAt = Date.now();
const detector = createTransform();
const variant = process.env.SCENARIO ?? 'handover';
if (!['handover', 'coverage-check'].includes(variant)) throw new Error('SCENARIO must be handover or coverage-check');
for (const [offset, event] of scenario({ runId, startAt, variant }).entries()) {
  const wait = startAt + (event.at - startAt) / 20 - Date.now();
  if (wait > 0) await delay(wait);
  for (const result of detector.process(event, { offset, topic: 'local-replay' })) {
    const response = await fetch(url, { method: 'POST', signal: AbortSignal.timeout(5000),
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${process.env.SINK_TOKEN ?? ''}` },
      body: JSON.stringify(result),
    });
    if (!response.ok) throw new Error(`Local projection failed: ${response.status} ${await response.text()}`);
    await response.body?.cancel();
  }
}
console.log(`Finished local-only trial ${runId}`);
