import { Kafka } from "kafkajs";

/**
 * CHECKER CONSUMER
 * Consumes: "ringcentral-events" AND "calls-pending"
 * Produces: "calls-ready" (if ready) OR "calls-pending" (if not ready)
 *
 * Simulates checking if RingCentral recording is available
 */

const kafka = new Kafka({
  clientId: "checker",
  brokers: ["localhost:9092"],
});

const admin = kafka.admin();
const consumer = kafka.consumer({ groupId: "checker-group" });
const producer = kafka.producer();

const TOPIC_EVENTS = "ringcentral-events";
const TOPIC_PENDING = "calls-pending";
const TOPIC_READY = "calls-ready";
const TOPIC_DLQ = "calls-dead-letter"; // Dead Letter Queue for failed calls

const MAX_RETRIES = 5; // For demo (in real life: 15 retries * 2 min = 30 min)
const RETRY_DELAY_MS = 3000; // 3 seconds for demo (in real life: 2 minutes)

// Metrics
let metrics = { processed: 0, ready: 0, retried: 0, failed: 0 };

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Track which calls are "ready" (simulated)
// In reality, you'd call RingCentral API
const readyAfterRetry: Record<string, number> = {};

async function setupTopics() {
  await admin.connect();
  const topics = await admin.listTopics();

  for (const topic of [TOPIC_PENDING, TOPIC_READY, TOPIC_DLQ]) {
    if (!topics.includes(topic)) {
      await admin.createTopics({ topics: [{ topic, numPartitions: 2 }] });
      console.log(`Created topic "${topic}"`);
    }
  }
  await admin.disconnect();
}

// Simulates checking RingCentral API for recording status
async function checkRecordingStatus(callId: string, retryCount: number): Promise<boolean> {
  // Simulate: recordings become ready after 2-4 retries
  if (!readyAfterRetry[callId]) {
    readyAfterRetry[callId] = Math.floor(Math.random() * 3) + 2; // Ready after 2-4 retries
  }

  return retryCount >= readyAfterRetry[callId];
}

async function processEvent(event: any) {
  metrics.processed++;
  const retryCount = event.retryCount || 0;
  const isReady = await checkRecordingStatus(event.callId, retryCount);

  if (isReady) {
    // Recording is ready - send to download queue
    await producer.send({
      topic: TOPIC_READY,
      messages: [{
        key: event.callId,
        value: JSON.stringify({
          ...event,
          readyAt: new Date().toISOString(),
        }),
      }],
    });
    metrics.ready++;
    console.log(`   ✅ READY after ${retryCount} retries → ${TOPIC_READY}`);
  } else {
    // Not ready - check retry limit
    const newRetryCount = retryCount + 1;

    if (newRetryCount > MAX_RETRIES) {
      // Send to Dead Letter Queue
      await producer.send({
        topic: TOPIC_DLQ,
        messages: [{
          key: event.callId,
          value: JSON.stringify({
            ...event,
            failedAt: new Date().toISOString(),
            reason: `Max retries (${MAX_RETRIES}) exceeded`,
          }),
        }],
      });
      metrics.failed++;
      console.log(`   ❌ FAILED → ${TOPIC_DLQ} (max retries exceeded)`);
      return;
    }

    // Re-queue with updated retry info
    await producer.send({
      topic: TOPIC_PENDING,
      messages: [{
        key: event.callId,
        value: JSON.stringify({
          ...event,
          retryCount: newRetryCount,
          lastCheckedAt: new Date().toISOString(),
        }),
      }],
    });
    metrics.retried++;
    console.log(`   ⏳ NOT READY, retry #${newRetryCount} → ${TOPIC_PENDING}`);
  }
}

async function main() {
  await setupTopics();
  await producer.connect();
  await consumer.connect();

  // Subscribe to BOTH topics
  await consumer.subscribe({ topics: [TOPIC_EVENTS, TOPIC_PENDING], fromBeginning: true });

  console.log("=".repeat(60));
  console.log("CHECKER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${TOPIC_EVENTS}, ${TOPIC_PENDING}`);
  console.log(`Producing: ${TOPIC_READY}, ${TOPIC_PENDING}, or ${TOPIC_DLQ}`);
  console.log(`Max retries: ${MAX_RETRIES}, Delay: ${RETRY_DELAY_MS}ms\n`);

  // Print metrics every 5 seconds
  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value!.toString());
      const retryCount = event.retryCount || 0;

      console.log(`\n📥 [${topic}] Call ${event.callId.slice(0, 8)}... (retry: ${retryCount})`);

      // If from pending topic, wait before checking
      if (topic === TOPIC_PENDING) {
        console.log(`   ⏱️  Waiting ${RETRY_DELAY_MS}ms before retry...`);
        await sleep(RETRY_DELAY_MS);
      }

      await processEvent(event);
    },
  });
}

main().catch(console.error);

process.on("SIGINT", async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});
