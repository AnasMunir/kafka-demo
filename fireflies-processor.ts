import { Kafka } from "kafkajs";

/**
 * FIREFLIES PROCESSOR
 * Consumes: "calls-uploaded" (after S3 upload completes)
 * Uses S3 URL to send to Fireflies API
 * SLOW: 5-10 seconds per file (simulating 30-60 min in real life)
 * RATE LIMITED: Max 3 concurrent (simulating 40 in real life)
 */

const kafka = new Kafka({
  clientId: "fireflies-processor",
  brokers: ["localhost:9092"],
});

const CONSUMER_ID = process.env.CONSUMER_ID || "1";
const consumer = kafka.consumer({ groupId: "fireflies-group" });
const TOPIC = "calls-uploaded";

const MAX_CONCURRENT = 3;
let activeRequests = 0;

// Idempotency: Track processed callIds (use Redis/DB in production)
const processedCalls = new Set<string>();
let metrics = { processed: 0, skipped: 0 };

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function acquireSlot() {
  while (activeRequests >= MAX_CONCURRENT) {
    await sleep(500);
  }
  activeRequests++;
}

function releaseSlot() {
  activeRequests--;
}

async function simulateFireflies(event: any) {
  const processingTime = Math.random() * 5000 + 5000; // 5-10 seconds
  console.log(`   S3 URL: ${event.s3Url}`);
  console.log(`   Processing (${(processingTime / 1000).toFixed(1)}s)...`);
  await sleep(processingTime);
  return { transcript: "...", summary: "..." };
}

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  console.log("=".repeat(60));
  console.log(`FIREFLIES PROCESSOR #${CONSUMER_ID}`);
  console.log("=".repeat(60));
  console.log(`Consumer Group: fireflies-group`);
  console.log(`Max Concurrent: ${MAX_CONCURRENT}`);
  console.log(`Listening: ${TOPIC}\n`);

  // Status printer
  setInterval(() => {
    console.log(`📊 [C${CONSUMER_ID}] Active: ${activeRequests}/${MAX_CONCURRENT} | ${JSON.stringify(metrics)}`);
  }, 3000);

  await consumer.run({
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning }) => {
      console.log(`\n📥 [C${CONSUMER_ID}] Batch: ${batch.messages.length} from P${batch.partition}`);

      const promises = batch.messages.map(async (message) => {
        if (!isRunning()) return;

        const event = JSON.parse(message.value!.toString());

        // Idempotency check
        if (processedCalls.has(event.callId)) {
          console.log(`   ⏭️  Skipping (already processed): ${event.callId.slice(0, 8)}...`);
          metrics.skipped++;
          resolveOffset(message.offset);
          return;
        }

        await acquireSlot();
        try {
          console.log(`\n🔥 [C${CONSUMER_ID}] Fireflies: ${event.caller}'s call`);
          await simulateFireflies(event);
          processedCalls.add(event.callId);
          metrics.processed++;
          console.log(`   ✅ Done | Total: ${metrics.processed}`);
          resolveOffset(message.offset);
          await heartbeat();
        } finally {
          releaseSlot();
        }
      });

      await Promise.all(promises);
    },
  });
}

main().catch(console.error);

process.on("SIGINT", async () => {
  await consumer.disconnect();
  process.exit(0);
});
