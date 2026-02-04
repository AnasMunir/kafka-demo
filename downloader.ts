import { Kafka } from "kafkajs";

/**
 * DOWNLOADER CONSUMER
 * Consumes: "ringcentral-events"
 * Produces: "calls-downloaded"
 * Simulates downloading audio files (1-5 seconds)
 */

const kafka = new Kafka({
  clientId: "downloader",
  brokers: ["localhost:9092"],
});

const admin = kafka.admin();
const consumer = kafka.consumer({ groupId: "downloader-group" });
const producer = kafka.producer();

const TOPIC_IN = "calls-ready"; // Changed: now consumes from ready queue
const TOPIC_OUT = "calls-downloaded";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Idempotency: Track processed callIds (use Redis/DB in production)
const processedCalls = new Set<string>();
let metrics = { processed: 0, skipped: 0 };

async function setupTopics() {
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(TOPIC_OUT)) {
    await admin.createTopics({
      topics: [{ topic: TOPIC_OUT, numPartitions: 2 }],
    });
    console.log(`Created topic "${TOPIC_OUT}"`);
  }
  await admin.disconnect();
}

async function simulateDownload(event: any): Promise<string> {
  const downloadTime = (event.estimatedSizeMB || 1) * 1000; // 1s per MB
  console.log(`   Downloading ${event.estimatedSizeMB}MB...`);
  await sleep(downloadTime);
  return `/tmp/recordings/${event.callId}.mp3`;
}

async function main() {
  await setupTopics();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC_IN, fromBeginning: true });

  console.log("=".repeat(60));
  console.log("DOWNLOADER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${TOPIC_IN} -> Producing: ${TOPIC_OUT}`);
  console.log(`Idempotency: Enabled (in-memory)\n`);

  // Print metrics every 5 seconds
  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  await consumer.run({
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning }) => {
      console.log(`\n📥 Batch: ${batch.messages.length} messages from P${batch.partition}`);

      const promises = batch.messages.map(async (message) => {
        if (!isRunning()) return;

        const event = JSON.parse(message.value!.toString());

        // Idempotency check: skip if already processed
        if (processedCalls.has(event.callId)) {
          console.log(`   ⏭️  Skipping (already processed): ${event.callId.slice(0, 8)}...`);
          metrics.skipped++;
          resolveOffset(message.offset);
          return;
        }

        console.log(`   ⬇️  Downloading: ${event.callId.slice(0, 8)}... (${event.estimatedSizeMB}MB)`);

        const localPath = await simulateDownload(event);

        await producer.send({
          topic: TOPIC_OUT,
          messages: [{
            key: event.callId,
            value: JSON.stringify({ ...event, localPath, downloadedAt: new Date().toISOString() }),
          }],
        });

        // Mark as processed
        processedCalls.add(event.callId);
        metrics.processed++;
        console.log(`   ✅ Done: ${event.callId.slice(0, 8)}...`);
        resolveOffset(message.offset);
        await heartbeat();
      });

      await Promise.all(promises);
      console.log(`   📤 Batch complete`);
    },
  });
}

main().catch(console.error);

process.on("SIGINT", async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});
