# Kafka Crash Course - RingCentral to Fireflies Pipeline

A demo project simulating a real-world Kafka pipeline for processing RingCentral call recordings through Fireflies.ai transcription service.

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                               KAFKA PIPELINE                                      │
├──────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  webhook-producer     checker           downloader       s3-uploader            │
│        │                 │                   │               │                   │
│        ▼                 ▼                   ▼               ▼                   │
│  ┌───────────┐    ┌───────────┐      ┌───────────┐   ┌───────────┐             │
│  │ringcentral│───▶│calls-ready│─────▶│  calls-   │──▶│  calls-   │             │
│  │  -events  │    └───────────┘      │downloaded │   │ uploaded  │             │
│  └───────────┘          │            └───────────┘   └─────┬─────┘             │
│                         │                                  │                    │
│                   ┌─────┴─────┐                            ▼                    │
│                   ▼           ▼                      ┌───────────┐              │
│             ┌──────────┐ ┌──────────┐               │ Fireflies │              │
│             │  calls-  │ │  calls-  │               │ Processor │              │
│             │ pending  │ │dead-letter│               │ (uses S3  │              │
│             │ (retry)  │ │  (DLQ)   │               │   URL)    │              │
│             └──────────┘ └──────────┘               └───────────┘              │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

## Components

| Service | File | Description |
|---------|------|-------------|
| **Webhook Producer** | `webhook-producer.ts` | Simulates RingCentral webhooks |
| **Checker** | `checker.ts` | Checks if recording is ready, handles retries |
| **Downloader** | `downloader.ts` | Downloads audio files |
| **S3 Uploader** | `s3-uploader.ts` | Uploads to S3, produces S3 URL |
| **Fireflies Processor** | `fireflies-processor.ts` | Transcribes calls using S3 URL (slow, rate-limited) |

## Topics

| Topic | Purpose |
|-------|---------|
| `ringcentral-events` | Raw webhook events |
| `calls-pending` | Calls waiting for recording to be ready |
| `calls-ready` | Recordings ready for download |
| `calls-downloaded` | Downloaded, ready for S3 upload |
| `calls-uploaded` | Uploaded to S3, ready for Fireflies (contains S3 URL) |
| `calls-dead-letter` | Failed after max retries |

## Features Demonstrated

- **Multi-topic pipeline** - Events flow through multiple stages
- **Retry pattern** - Pending calls retry until recording is ready
- **Dead Letter Queue** - Failed events captured for review
- **Sequential processing** - Fireflies waits for S3 upload to get the S3 URL
- **Rate Limiting** - Fireflies processor respects concurrent request limits
- **Idempotency** - Duplicate processing prevention
- **Batch Processing** - Parallel processing within batches

## Why Idempotency?

Kafka guarantees **at-least-once delivery**, not exactly-once. This means the same message can be delivered multiple times due to:

1. **Consumer crashes** - If your consumer crashes after processing but before committing the offset, Kafka redelivers the message when it restarts
2. **Rebalancing** - When consumers join/leave a group, partitions get reassigned and some messages may be reprocessed
3. **Network issues** - Offset commits can fail, causing redelivery

**Without idempotency:**
```
Message arrives → Download file → Crash before offset commit
                → Kafka redelivers → Download same file AGAIN
                → Wasted bandwidth, duplicate S3 uploads, double Fireflies charges
```

**With idempotency:**
```
Message arrives → Check: "Did I process this callId before?"
                → Yes? Skip it
                → No? Process it, then remember the callId
```

For this pipeline specifically:
- **Downloader**: Downloading a 30MB file twice wastes bandwidth
- **S3 Uploader**: Uploading duplicates costs money and creates confusion
- **Fireflies**: Each API call costs money and takes 30-60 minutes - duplicates are expensive

In production, replace the in-memory `Set` with Redis or PostgreSQL so the idempotency check survives restarts.

## Why Metrics?

Metrics help answer operational questions:

| Metric | Question it answers |
|--------|---------------------|
| `processed` | How many calls have we handled? |
| `skipped` | Are we getting duplicate deliveries? (High skip = rebalancing issues) |
| `failed` | Are recordings not becoming available? (Alert if DLQ grows) |
| `retried` | How long are recordings taking to be ready? |

In production, export these to Prometheus/Grafana to:
- Set up alerts (e.g., "alert if DLQ > 100 in 1 hour")
- Debug issues ("why did processing slow down at 3pm?")
- Capacity planning ("we're processing 5000/day, can we handle 10000?")

For the demo, they show what's happening in real-time so you can see the pipeline working.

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
```

## Running the Demo

### Quick Start (Recommended)

Run everything with a single command:

```bash
./run.sh
# or
bun run start
```

This will:
1. Check if Docker is running
2. Start Kafka container if needed
3. Start all consumer services
4. Run the webhook producer to generate events
5. Handle cleanup on Ctrl+C

### Manual Setup (Alternative)

If you prefer to run services individually in separate terminals:

```bash
# Terminal 1: Start Kafka
bun run docker:up

# Terminal 2: Checker (handles retries)
bun run checker

# Terminal 3: Downloader
bun run downloader

# Terminal 4: S3 Uploader
bun run s3-uploader

# Terminal 5: Fireflies Processor
CONSUMER_ID=1 bun run fireflies

# Terminal 6: Send webhook events
bun run producer
```

### Available Scripts

| Command | Description |
|---------|-------------|
| `bun run start` | Run the full pipeline (recommended) |
| `bun run docker:up` | Start Kafka container |
| `bun run docker:down` | Stop Kafka container |
| `bun run docker:logs` | View Kafka logs |
| `bun run producer` | Run webhook producer only |
| `bun run checker` | Run checker service only |
| `bun run downloader` | Run downloader service only |
| `bun run s3-uploader` | Run S3 uploader only |
| `bun run fireflies` | Run Fireflies processor only |

## What to Observe

1. **Webhook Producer** sends 10 call events
2. **Checker** receives events, some need retries (not ready yet)
3. **Pending calls** retry every 3 seconds until ready
4. **Ready calls** flow to Downloader
5. **Downloaded calls** go to S3 Uploader
6. **S3 Uploader** uploads quickly and produces S3 URL to `calls-uploaded`
7. **Fireflies** receives S3 URL and processes slowly (3 concurrent max)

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

## Production: Fireflies Retry Strategy

Fireflies API can process 40 concurrent calls and returns a cooldown period when rate limited.

### Failure Types

| Failure Type | Example | Should Retry? |
|--------------|---------|---------------|
| **Rate limit (429)** | Hit 40 concurrent limit | Yes, after cooldown |
| **Temporary (5xx, timeout)** | Server error, network issue | Yes, with backoff |
| **Permanent (4xx)** | Invalid audio, bad request | No, send to DLQ |

### Retry Options

**Option 1: Semaphore prevents rate limits**
- Set `MAX_CONCURRENT = 35-38` (buffer below 40 limit)
- Semaphore blocks new requests until slot opens
- Simple, but doesn't handle other failures

**Option 2: Inline retry (simple)**
```
Rate limit hit → Sleep for cooldown → Retry in same consumer
```
- Problem: Blocks the consumer slot for 30-60 min while waiting
- Problem: Lost on consumer restart

**Option 3: Retry topic pattern (robust)**
```
Rate limit hit → Publish to fireflies-pending with cooldown timestamp
              → Consumer picks it up later, checks if cooldown passed
              → Retry or wait more
```
- Benefit: Doesn't block slots
- Benefit: Survives restarts
- Benefit: Can monitor pending queue size

### Recommended Approach

1. **Set semaphore to 35-38** (buffer below 40 limit)
2. **For rate limits (429):** Retry topic with the cooldown period from API response
3. **For 5xx errors:** Retry topic with exponential backoff
4. **For 4xx errors:** Immediate DLQ (don't retry bad data)

### Implementation Flow

```
calls-uploaded ─┬─► Fireflies Success ─► Done (marked idempotent)
                │
                └─► Fireflies Fails ─► fireflies-pending (retry with cooldown)
                                              │
                                              └─► fireflies-dead-letter (after max retries)
```

### New Topics Needed

| Topic | Purpose |
|-------|---------|
| `fireflies-pending` | Failed API calls waiting to retry |
| `fireflies-dead-letter` | Permanently failed after max retries |

## Cleanup

```bash
# Stop Kafka
bun run docker:down

# Remove all data (including stored messages)
docker-compose down -v
```

## License

MIT
