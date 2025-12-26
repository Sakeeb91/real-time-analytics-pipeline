# Real-Time Analytics Pipeline

A production-grade streaming analytics platform built with pure functional Scala, designed to ingest, process, and visualize high-throughput event data in real-time.

## Overview

This project implements a complete real-time analytics pipeline capable of processing 100+ events per second with sub-second latency. The architecture follows modern streaming patterns using Kafka for message brokering, FS2 Streams for functional stream processing, ClickHouse for OLAP storage, and GraphQL for flexible querying.

## Architecture

```
Event Producers → HTTP API → Kafka → FS2 Stream Processor → ClickHouse/Redis → GraphQL API → Dashboard
```

### Core Components

- **Ingestion Layer**: HTTP endpoints built with http4s and Cats Effect for receiving events
- **Message Broker**: Apache Kafka with Schema Registry for durable, ordered event streaming
- **Stream Processor**: FS2 Kafka-based processing with windowing, enrichment, and aggregation
- **Storage Layer**: ClickHouse for analytical queries, Redis for real-time state and caching
- **Query Layer**: Caliban GraphQL server with WebSocket subscriptions for live updates
- **Dashboard**: React-based visualization with real-time charts and metrics

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Language | Scala 3 | Type-safe functional programming |
| Effect System | Cats Effect 3 | Async/concurrent programming |
| Stream Processing | FS2 + fs2-kafka | Functional stream processing |
| Message Broker | Apache Kafka | Event streaming and durability |
| Schema Management | Confluent Schema Registry | Avro schema evolution |
| OLAP Database | ClickHouse | Fast analytical queries |
| Cache/State | Redis | Real-time counters and leaderboards |
| API | Caliban GraphQL | Type-safe GraphQL with subscriptions |
| HTTP Server | http4s | Functional HTTP server |
| Serialization | Circe (JSON), Vulcan (Avro) | Type-safe encoding/decoding |

## Features

- Real-time event ingestion via REST API
- Configurable windowing strategies (tumbling, sliding, session)
- Pre-aggregated metrics with automatic rollups
- GraphQL queries and real-time subscriptions
- Horizontal scalability through Kafka partitioning
- Exactly-once processing semantics
- Comprehensive observability with Prometheus/Grafana

## Project Structure

```
analytics-pipeline/
├── docker/                 # Docker Compose infrastructure
├── modules/
│   ├── common/            # Shared domain types and codecs
│   ├── ingestion/         # HTTP API and Kafka producer
│   ├── processor/         # FS2 stream processing engine
│   ├── storage/           # ClickHouse and Redis clients
│   └── api/               # GraphQL server
├── dashboard/             # React frontend
└── docs/                  # Architecture and implementation docs
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- JDK 17+
- sbt 1.9+
- Node.js 18+ (for dashboard)

### Quick Start

```bash
# Start infrastructure
cd docker
docker-compose up -d

# Compile and run
sbt compile
sbt "ingestion/run"
```

### Verification

```bash
# Check services
curl http://localhost:8080/api/v1/health

# Send test event
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"eventType": "pageView", "url": "/home", "sessionId": "abc123"}'
```

## Documentation

- [Implementation Plan](docs/IMPLEMENTATION_PLAN.md) - Detailed development roadmap
- [Architecture Decision Records](docs/adr/) - Key technical decisions
- [API Reference](docs/API.md) - GraphQL schema and REST endpoints
- [Operations Guide](docs/OPERATIONS.md) - Deployment and monitoring

## Development Status

This project is under active development. See the [GitHub Issues](../../issues) for current progress and planned features.

## License

MIT License - see [LICENSE](LICENSE) for details.
