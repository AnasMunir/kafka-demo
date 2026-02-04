# Kafka Crash Course - RingCentral to Fireflies Pipeline

A demo project simulating a real-world Kafka pipeline for processing RingCentral call recordings through Fireflies.ai transcription service.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              KAFKA PIPELINE                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  webhook-producer     checker           downloader       s3-uploader       │
│        │                 │                   │               │              │
│        ▼                 ▼                   ▼               ▼              │
│  ┌───────────┐    ┌───────────┐      ┌───────────┐   ┌───────────┐        │
│  │ringcentral│───▶│calls-ready│─────▶│  calls-   │──▶│   S3      │        │
│  │  -events  │    └───────────┘      │downloaded │   │  Upload   │        │
│  └───────────┘          │            └───────────┘   └───────────┘        │
│                         │                   │                              │
│                   ┌─────┴─────┐             │        ┌───────────┐        │
│                   ▼           ▼             └───────▶│ Fireflies │        │
│             ┌──────────┐ ┌──────────┐               │ Processor │        │
│             │  calls-  │ │  calls-  │               └───────────┘        │
│             │ pending  │ │dead-letter│                                    │
│             │ (retry)  │ │  (DLQ)   │                                    │
│             └──────────┘ └──────────┘                                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Components

| Service | File | Description |
|---------|------|-------------|
| **Webhook Producer** | `webhook-producer.ts` | Simulates RingCentral webhooks |
| **Checker** | `checker.ts` | Checks if recording is ready, handles retries |
| **Downloader** | `downloader.ts` | Downloads audio files |
| **S3 Uploader** | `s3-uploader.ts` | Uploads to S3 (fast) |
| **Fireflies Processor** | `fireflies-processor.ts` | Transcribes calls (slow, rate-limited) |

## Topics

| Topic | Purpose |
|-------|---------|
| `ringcentral-events` | Raw webhook events |
| `calls-pending` | Calls waiting for recording to be ready |
| `calls-ready` | Recordings ready for download |
| `calls-downloaded` | Downloaded, ready for S3/Fireflies |
| `calls-dead-letter` | Failed after max retries |

## Features Demonstrated

- **Multi-topic pipeline** - Events flow through multiple stages
- **Retry pattern** - Pending calls retry until recording is ready
- **Dead Letter Queue** - Failed events captured for review
- **Consumer Groups** - S3 and Fireflies process same messages independently
- **Rate Limiting** - Fireflies processor respects concurrent request limits
- **Idempotency** - Duplicate processing prevention
- **Batch Processing** - Parallel processing within batches

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) - For running Kafka
- [Bun](https://bun.sh/) - JavaScript runtime

## Installation

```bash
# Clone the repository
git clone <repo-url>
cd kafka-crash-course

# Install dependencies
bun install

# Start Kafka
docker compose up -d

# Wait a few seconds for Kafka to be ready
sleep 5
```

## Running the Demo

Open 5 terminal windows and run in order:

```bash
# Terminal 1: Checker (handles retries)
bun run checker.ts

# Terminal 2: Downloader
bun run downloader.ts

# Terminal 3: S3 Uploader
bun run s3-uploader.ts

# Terminal 4: Fireflies Processor
CONSUMER_ID=1 bun run fireflies-processor.ts

# Terminal 5: Send webhook events
bun run webhook-producer.ts
```

## What to Observe

1. **Webhook Producer** sends 10 call events
2. **Checker** receives events, some need retries (not ready yet)
3. **Pending calls** retry every 3 seconds until ready
4. **Ready calls** flow to Downloader
5. **Downloaded calls** go to both S3 and Fireflies (different consumer groups)
6. **S3** finishes quickly
7. **Fireflies** processes slowly (3 concurrent max)

## Scaling

Run multiple Fireflies processors:

```bash
# Terminal A
CONSUMER_ID=1 bun run fireflies-processor.ts

# Terminal B
CONSUMER_ID=2 bun run fireflies-processor.ts
```

Kafka automatically distributes partitions between them.

## Configuration

| Variable | Location | Default | Description |
|----------|----------|---------|-------------|
| `MAX_RETRIES` | checker.ts | 5 | Max retry attempts |
| `RETRY_DELAY_MS` | checker.ts | 3000 | Delay between retries |
| `MAX_CONCURRENT` | fireflies-processor.ts | 3 | Max concurrent Fireflies calls |
| `NUM_PARTITIONS` | webhook-producer.ts | 2 | Topic partitions |

## Useful Kafka Commands

```bash
# List all topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe a topic
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic ringcentral-events

# View messages in a topic
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic calls-dead-letter --from-beginning

# Delete a topic
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic <topic-name>
```

## Production Considerations

1. **Idempotency Storage** - Replace in-memory Sets with Redis/PostgreSQL
2. **Retry Delay** - Increase to 2 minutes for real RingCentral
3. **Max Retries** - Increase to 15 for 30-minute wait
4. **Dead Letter Monitoring** - Alert on DLQ growth
5. **Metrics** - Export to Prometheus/Grafana
6. **Consumer Groups** - Ensure unique group IDs per service

## Cleanup

```bash
# Stop Kafka
docker compose down

# Remove all data (including stored messages)
docker compose down -v
```

## License

MIT
