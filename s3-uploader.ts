import { Kafka } from "kafkajs";

/**
 * S3 UPLOADER CONSUMER
 * Consumes: "calls-downloaded"
 * Consumer Group: "s3-uploader-group" (separate from Fireflies)
 * Fast: 1-2 seconds per file
 */

const kafka = new Kafka({
  clientId: "s3-uploader",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "s3-uploader-group" });
const TOPIC = "calls-downloaded";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Idempotency: Track uploaded callIds (use Redis/DB in production)
const uploadedCalls = new Set<string>();
let metrics = { uploaded: 0, skipped: 0 };

async function simulateS3Upload(event: any): Promise<string> {
  const uploadTime = Math.random() * 1000 + 1000; // 1-2 seconds
  await sleep(uploadTime);
  return `s3://my-bucket/recordings/${event.callId}.mp3`;
}

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  console.log("=".repeat(60));
  console.log("S3 UPLOADER SERVICE");
  console.log("=".repeat(60));
  console.log(`Consumer Group: s3-uploader-group`);
  console.log(`Listening: ${TOPIC}`);
  console.log(`Idempotency: Enabled (in-memory)\n`);

  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value!.toString());

      // Idempotency check
      if (uploadedCalls.has(event.callId)) {
        console.log(`   ⏭️  Skipping (already uploaded): ${event.callId.slice(0, 8)}...`);
        metrics.skipped++;
        return;
      }

      console.log(`\n☁️  Uploading: ${event.callId.slice(0, 8)}...`);
      await simulateS3Upload(event);

      uploadedCalls.add(event.callId);
      metrics.uploaded++;
      console.log(`   ✅ Uploaded to S3 | Total: ${metrics.uploaded}`);
    },
  });
}

main().catch(console.error);

process.on("SIGINT", async () => {
  await consumer.disconnect();
  process.exit(0);
});
