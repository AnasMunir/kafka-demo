import { Kafka } from "kafkajs";
import { randomUUID } from "crypto";

/**
 * WEBHOOK PRODUCER
 * Simulates RingCentral sending webhook events when calls end
 * Produces to: "ringcentral-events"
 */

const kafka = new Kafka({
  clientId: "ringcentral-webhook",
  brokers: ["localhost:9092"],
});

const admin = kafka.admin();
const producer = kafka.producer();

const TOPIC = "ringcentral-events";
const NUM_PARTITIONS = 2;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Simulated call durations (affects file size)
const callDurations = [30, 60, 120, 300, 600, 900]; // seconds
const callers = ["john", "sarah", "mike", "emma", "david", "lisa"];

const randomFrom = <T>(arr: T[]): T => arr[Math.floor(Math.random() * arr.length)]!;

async function setupTopic() {
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(TOPIC)) {
    await admin.createTopics({
      topics: [{ topic: TOPIC, numPartitions: NUM_PARTITIONS }],
    });
    console.log(`Created topic "${TOPIC}" with ${NUM_PARTITIONS} partitions`);
  }
  await admin.disconnect();
}

async function simulateWebhook(eventNumber: number) {
  const callId = randomUUID();
  const duration = randomFrom(callDurations);
  const caller = randomFrom(callers);

  // Simulated RingCentral webhook payload
  const event = {
    callId,
    caller,
    duration,
    audioUrl: `https://media.ringcentral.com/recordings/${callId}.mp3`,
    timestamp: new Date().toISOString(),
    // Estimated file size based on duration (roughly 1MB per minute)
    estimatedSizeMB: Math.round(duration / 60),
  };

  await producer.send({
    topic: TOPIC,
    messages: [{ key: callId, value: JSON.stringify(event) }],
  });

  console.log(
    `📞 Webhook #${eventNumber}: Call from ${caller} (${duration}s, ~${event.estimatedSizeMB}MB)`
  );
}

async function main() {
  await setupTopic();
  await producer.connect();

  console.log("=".repeat(60));
  console.log("RINGCENTRAL WEBHOOK SIMULATOR");
  console.log("=".repeat(60));
  console.log(`Topic: ${TOPIC}`);
  console.log("Simulating incoming call recording webhooks...\n");

  // Simulate 10 webhook events
  for (let i = 1; i <= 10; i++) {
    await simulateWebhook(i);
    await sleep(Math.random() * 200 + 100); // 100-300ms between webhooks
  }

  console.log("\nAll webhooks sent to Kafka");
  await producer.disconnect();
}

main().catch(console.error);
