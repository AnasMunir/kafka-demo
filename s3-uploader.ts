import { Kafka } from "kafkajs";

/**
 * S3 UPLOADER CONSUMER
 * Consumes: "calls-downloaded"
 * Produces: "calls-uploaded" (with S3 URL for Fireflies)
 * Fast: 1-2 seconds per file
 */

const kafka = new Kafka({
  clientId: "s3-uploader",
  brokers: ["localhost:9092"],
});

const admin = kafka.admin();
const consumer = kafka.consumer({ groupId: "s3-uploader-group" });
const producer = kafka.producer();

const TOPIC_IN = "calls-downloaded";
const TOPIC_OUT = "calls-uploaded";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Idempotency: Track uploaded callIds (use Redis/DB in production)
const uploadedCalls = new Set<string>();
let metrics = { uploaded: 0, skipped: 0 };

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

async function simulateS3Upload(event: any): Promise<string> {
  const uploadTime = Math.random() * 1000 + 1000; // 1-2 seconds
  await sleep(uploadTime);
  return `s3://my-bucket/recordings/${event.callId}.mp3`;
}

async function main() {
  await setupTopics();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC_IN, fromBeginning: true });

  console.log("=".repeat(60));
  console.log("S3 UPLOADER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${TOPIC_IN} -> Producing: ${TOPIC_OUT}`);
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
      const s3Url = await simulateS3Upload(event);

      // Produce to calls-uploaded with S3 URL for Fireflies
      await producer.send({
        topic: TOPIC_OUT,
        messages: [{
          key: event.callId,
          value: JSON.stringify({
            ...event,
            s3Url,
            uploadedAt: new Date().toISOString(),
          }),
        }],
      });

      uploadedCalls.add(event.callId);
      metrics.uploaded++;
      console.log(`   ✅ Uploaded to S3 | Total: ${metrics.uploaded}`);
    },
  });
}

main().catch(console.error);

process.on("SIGINT", async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});
