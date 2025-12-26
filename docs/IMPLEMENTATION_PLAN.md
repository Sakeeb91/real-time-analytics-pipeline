# Implementation Plan: Real-Time Analytics Pipeline

**Author:** Expert Software Architect
**Version:** 1.0
**Target Throughput:** 100+ events/second
**Technology Stack:** Scala 3, Cats Effect, FS2, Kafka, ClickHouse, Redis, Caliban GraphQL

---

## Table of Contents

1. [Executive Summary](#executive-summary)
2. [Architecture Overview](#architecture-overview)
3. [Phase 0: Foundation](#phase-0-foundation)
4. [Phase 1: Ingestion Layer](#phase-1-ingestion-layer)
5. [Phase 2: Stream Processing](#phase-2-stream-processing)
6. [Phase 3: Storage Layer](#phase-3-storage-layer)
7. [Phase 4: GraphQL API](#phase-4-graphql-api)
8. [Phase 5: Dashboard and Polish](#phase-5-dashboard-and-polish)
9. [Cross-Cutting Concerns](#cross-cutting-concerns)
10. [Testing Strategy](#testing-strategy)
11. [Risk Mitigation](#risk-mitigation)

---

## Executive Summary

This document outlines the implementation of a production-grade real-time analytics pipeline. The system is designed to:

- Ingest events via HTTP API with schema validation
- Buffer and distribute events through Apache Kafka
- Process streams using FS2 with windowing and aggregation
- Store raw events and pre-aggregated metrics in ClickHouse
- Cache real-time state in Redis for sub-10ms queries
- Expose data through GraphQL with WebSocket subscriptions
- Visualize metrics in a React dashboard

The architecture prioritizes **functional purity**, **type safety**, and **operational simplicity** while maintaining production-grade reliability.

---

## Architecture Overview

### System Topology

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           EVENT SOURCES                                       │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                           │
│  │  Web App    │  │  Mobile     │  │   IoT       │                           │
│  │  (Browser)  │  │  (iOS/And)  │  │  Devices    │                           │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘                           │
└─────────┼────────────────┼────────────────┼──────────────────────────────────┘
          │                │                │
          └────────────────┼────────────────┘
                           ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                        INGESTION LAYER                                        │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  HTTP Server (http4s + Cats Effect)                                    │  │
│  │  • POST /api/v1/events        - Single event ingestion                 │  │
│  │  • POST /api/v1/events/batch  - Batch ingestion (up to 1000)           │  │
│  │  • GET  /api/v1/health        - Health check                           │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                    │                                          │
│                                    ▼                                          │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Validation & Enrichment                                               │  │
│  │  • JSON schema validation     • Assign eventId (if missing)            │  │
│  │  • Deduplication check        • Add server timestamp                   │  │
│  │  • Rate limiting              • Serialize to Avro                      │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                    │                                          │
│                                    ▼                                          │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Kafka Producer (fs2-kafka)                                            │  │
│  │  • Topic: raw-events          • Partitioning: by sessionId             │  │
│  │  • Acks: all                  • Compression: lz4                       │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                          KAFKA CLUSTER                                        │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐               │
│  │  raw-events     │  │  enriched       │  │  aggregated     │               │
│  │  (3 partitions) │  │  (3 partitions) │  │  (1 partition)  │               │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘               │
│                                                                               │
│  Schema Registry: Avro schemas with compatibility checks                      │
└──────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                      STREAM PROCESSING (FS2)                                  │
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Consumer Group: analytics-processor                                   │  │
│  │                                                                        │  │
│  │  kafkaConsumer                                                         │  │
│  │    .stream                                                             │  │
│  │    .through(deserializePipe)     // Avro → Case Class                  │  │
│  │    .through(enrichmentPipe)      // Add dimensions, geo, device        │  │
│  │    .through(routingPipe)         // Fan-out to processing streams      │  │
│  │                                                                        │  │
│  │  Processing Streams (parallel):                                        │  │
│  │  ┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐        │  │
│  │  │ Tumbling Window  │ │ Sliding Window   │ │ Session Window   │        │  │
│  │  │ (1 minute)       │ │ (5m / 1m slide)  │ │ (30m gap)        │        │  │
│  │  └────────┬─────────┘ └────────┬─────────┘ └────────┬─────────┘        │  │
│  │           │                    │                    │                  │  │
│  │           └────────────────────┼────────────────────┘                  │  │
│  │                                ▼                                       │  │
│  │  ┌──────────────────────────────────────────────────────────────────┐  │  │
│  │  │  Aggregation Engine                                              │  │  │
│  │  │  • Count, Sum, Average                                           │  │  │
│  │  │  • Distinct Count (HyperLogLog)                                  │  │  │
│  │  │  • Percentiles (T-Digest)                                        │  │  │
│  │  │  • Top-K (Count-Min Sketch)                                      │  │  │
│  │  └──────────────────────────────────────────────────────────────────┘  │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                     │                                         │
│                    ┌────────────────┼────────────────┐                        │
│                    ▼                ▼                ▼                        │
│              ┌──────────┐    ┌──────────┐    ┌──────────┐                     │
│              │ Raw Sink │    │ Agg Sink │    │ RT Sink  │                     │
│              │(ClickHse)│    │(ClickHse)│    │ (Redis)  │                     │
│              └──────────┘    └──────────┘    └──────────┘                     │
└──────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                          STORAGE LAYER                                        │
│                                                                               │
│  ┌─────────────────────────────────┐  ┌─────────────────────────────────┐    │
│  │         ClickHouse              │  │           Redis                 │    │
│  │                                 │  │                                 │    │
│  │  Tables:                        │  │  Structures:                    │    │
│  │  • events (raw, TTL 30d)        │  │  • rt:counters:* (HASH)         │    │
│  │  • metrics_1m (aggregates)      │  │  • sessions:* (HASH, TTL 30m)   │    │
│  │  • metrics_1h (rollup view)     │  │  • leaderboard:* (ZSET)         │    │
│  │  • metrics_1d (rollup view)     │  │  • cache:* (STRING, TTL 60s)    │    │
│  │                                 │  │                                 │    │
│  │  Access: < 100ms                │  │  Access: < 10ms                 │    │
│  └─────────────────────────────────┘  └─────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                           QUERY LAYER                                         │
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Caliban GraphQL Server                                                │  │
│  │                                                                        │  │
│  │  Queries:                                                              │  │
│  │  • timeseries(metric, timeRange, granularity, filters, groupBy)        │  │
│  │  • topK(metric, dimension, k, timeRange)                               │  │
│  │  • funnel(steps, timeRange)                                            │  │
│  │  • retention(cohortDate, periods)                                      │  │
│  │                                                                        │  │
│  │  Subscriptions:                                                        │  │
│  │  • liveMetrics(metrics, interval) → Stream[MetricSnapshot]             │  │
│  │  • alerts(conditions) → Stream[Alert]                                  │  │
│  │                                                                        │  │
│  │  Query Router:                                                         │  │
│  │  • timeRange < 1h && realtime → Redis                                  │  │
│  │  • timeRange < 30d           → ClickHouse                              │  │
│  │  • Cross-boundary            → Parallel fetch + merge                  │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                          DASHBOARD (React)                                    │
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │  Components:                                                           │  │
│  │  • LiveCounter      - Real-time event counters with animation          │  │
│  │  • TimeSeriesChart  - Historical data with live overlay (Recharts)     │  │
│  │  • TopKTable        - Leaderboards with sparklines                     │  │
│  │  • FunnelChart      - Conversion funnel visualization                  │  │
│  │  • AlertPanel       - Active alerts with severity indicators           │  │
│  │  • QueryBuilder     - Interactive filter and dimension selector        │  │
│  │                                                                        │  │
│  │  Data Flow:                                                            │  │
│  │  • Apollo Client for GraphQL queries                                   │  │
│  │  • graphql-ws for WebSocket subscriptions                              │  │
│  │  • Local state caching with normalization                              │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Technology Rationale

| Decision | Choice | Rationale | Alternatives Considered |
|----------|--------|-----------|------------------------|
| **Language** | Scala 3 | Type safety, FP support, JVM ecosystem, modern syntax | Kotlin (less FP), Rust (steeper curve) |
| **Effect System** | Cats Effect 3 | Mature, well-documented, composable, resource-safe | ZIO (equally valid), Monix (smaller community) |
| **Streaming** | FS2 | Pure FP, backpressure-native, composes with CE3 | Akka Streams (not pure FP), ZIO Streams |
| **Kafka Client** | fs2-kafka | FS2-native, proper resource management | Java client (not FP), alpakka (Akka-based) |
| **OLAP Database** | ClickHouse | Columnar, fast aggregations, easy to operate | TimescaleDB (slower), Druid (complex) |
| **Cache** | Redis | Simple, fast, sorted sets for leaderboards | Memcached (fewer features) |
| **GraphQL** | Caliban | Scala 3 native, type-safe, subscription support | Sangria (Scala 2), GraphQL Java |
| **HTTP** | http4s | FS2-based, pure FP, composable middleware | Tapir (valid), akka-http (not FP) |
| **Serialization** | Avro + Schema Registry | Compact binary, schema evolution, industry standard | Protobuf (no registry), JSON (verbose) |

---

## Phase 0: Foundation

**Objective:** Establish development environment and validate basic connectivity between all components.

### 0.1 Infrastructure Setup

#### Docker Compose Configuration

```yaml
# docker/docker-compose.yml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    hostname: zookeeper
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    healthcheck:
      test: echo ruok | nc localhost 2181 | grep imok
      interval: 10s
      timeout: 5s
      retries: 5

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    healthcheck:
      test: kafka-broker-api-versions --bootstrap-server localhost:9092
      interval: 10s
      timeout: 10s
      retries: 5

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    hostname: schema-registry
    container_name: schema-registry
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
    healthcheck:
      test: curl -f http://localhost:8081/subjects || exit 1
      interval: 10s
      timeout: 5s
      retries: 5

  clickhouse:
    image: clickhouse/clickhouse-server:23.8
    hostname: clickhouse
    container_name: clickhouse
    ports:
      - "8123:8123"
      - "9000:9000"
    volumes:
      - clickhouse-data:/var/lib/clickhouse
      - ./clickhouse/init:/docker-entrypoint-initdb.d
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    healthcheck:
      test: wget --no-verbose --tries=1 --spider http://localhost:8123/ping || exit 1
      interval: 10s
      timeout: 5s
      retries: 5

  redis:
    image: redis:7-alpine
    hostname: redis
    container_name: redis
    ports:
      - "6379:6379"
    command: redis-server --appendonly yes
    volumes:
      - redis-data:/data
    healthcheck:
      test: redis-cli ping | grep PONG
      interval: 10s
      timeout: 5s
      retries: 5

  prometheus:
    image: prom/prometheus:v2.47.0
    hostname: prometheus
    container_name: prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
      - prometheus-data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.path=/prometheus'

  grafana:
    image: grafana/grafana:10.1.0
    hostname: grafana
    container_name: grafana
    ports:
      - "3001:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
      - GF_USERS_ALLOW_SIGN_UP=false
    volumes:
      - grafana-data:/var/lib/grafana
      - ./grafana/provisioning:/etc/grafana/provisioning

volumes:
  clickhouse-data:
  redis-data:
  prometheus-data:
  grafana-data:
```

### 0.2 Project Structure

```
analytics-pipeline/
├── docker/
│   ├── docker-compose.yml
│   ├── clickhouse/
│   │   └── init/
│   │       └── 01_schema.sql
│   ├── prometheus/
│   │   └── prometheus.yml
│   └── grafana/
│       └── provisioning/
│           └── datasources/
│               └── datasources.yml
├── modules/
│   ├── common/
│   │   └── src/
│   │       ├── main/scala/analytics/
│   │       │   ├── domain/
│   │       │   │   ├── Event.scala
│   │       │   │   ├── Metric.scala
│   │       │   │   └── Window.scala
│   │       │   ├── codecs/
│   │       │   │   ├── JsonCodecs.scala
│   │       │   │   └── AvroCodecs.scala
│   │       │   └── config/
│   │       │       └── AppConfig.scala
│   │       └── test/scala/analytics/
│   │           └── codecs/
│   │               └── CodecSpec.scala
│   ├── ingestion/
│   │   └── src/main/scala/analytics/ingestion/
│   │       ├── Main.scala
│   │       ├── routes/
│   │       │   └── EventRoutes.scala
│   │       ├── services/
│   │       │   ├── EventService.scala
│   │       │   └── KafkaProducer.scala
│   │       └── validation/
│   │           └── EventValidator.scala
│   ├── processor/
│   │   └── src/main/scala/analytics/processor/
│   │       ├── Main.scala
│   │       ├── streams/
│   │       │   ├── EventStream.scala
│   │       │   └── AggregationStream.scala
│   │       ├── windows/
│   │       │   ├── TumblingWindow.scala
│   │       │   ├── SlidingWindow.scala
│   │       │   └── SessionWindow.scala
│   │       └── aggregations/
│   │           ├── Counter.scala
│   │           ├── HyperLogLog.scala
│   │           └── TDigest.scala
│   ├── storage/
│   │   └── src/main/scala/analytics/storage/
│   │       ├── clickhouse/
│   │       │   ├── ClickHouseClient.scala
│   │       │   └── Queries.scala
│   │       └── redis/
│   │           ├── RedisClient.scala
│   │           └── Structures.scala
│   └── api/
│       └── src/main/scala/analytics/api/
│           ├── Main.scala
│           ├── schema/
│           │   ├── Schema.scala
│           │   ├── Queries.scala
│           │   └── Subscriptions.scala
│           └── resolvers/
│               ├── TimeseriesResolver.scala
│               └── TopKResolver.scala
├── dashboard/
│   ├── package.json
│   └── src/
│       ├── App.tsx
│       ├── components/
│       └── hooks/
├── project/
│   ├── build.properties
│   └── plugins.sbt
├── build.sbt
├── .scalafmt.conf
├── .scalafix.conf
└── docs/
    ├── IMPLEMENTATION_PLAN.md
    ├── adr/
    └── runbook/
```

### 0.3 Build Configuration

```scala
// build.sbt
ThisBuild / scalaVersion := "3.3.1"
ThisBuild / organization := "com.analytics"
ThisBuild / version      := "0.1.0-SNAPSHOT"

// Compiler options for Scala 3
ThisBuild / scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xfatal-warnings",
  "-Ykind-projector:underscores"
)

// Dependency versions
val catsEffectVersion = "3.5.2"
val fs2Version        = "3.9.3"
val fs2KafkaVersion   = "3.2.0"
val http4sVersion     = "0.23.23"
val circeVersion      = "0.14.6"
val calibanVersion    = "2.4.3"
val doobieVersion     = "1.0.0-RC4"
val redis4catsVersion = "1.5.1"
val vulcanVersion     = "1.9.0"
val pureconfigVersion = "0.17.4"
val log4catsVersion   = "2.6.0"
val munitCEVersion    = "1.0.7"

lazy val root = (project in file("."))
  .aggregate(common, ingestion, processor, storage, api)
  .settings(
    name := "analytics-pipeline",
    publish / skip := true
  )

lazy val common = (project in file("modules/common"))
  .settings(
    name := "common",
    libraryDependencies ++= Seq(
      // Core
      "org.typelevel"         %% "cats-effect"         % catsEffectVersion,
      "co.fs2"                %% "fs2-core"            % fs2Version,

      // JSON
      "io.circe"              %% "circe-core"          % circeVersion,
      "io.circe"              %% "circe-generic"       % circeVersion,
      "io.circe"              %% "circe-parser"        % circeVersion,

      // Avro
      "com.github.fd4s"       %% "vulcan"              % vulcanVersion,
      "com.github.fd4s"       %% "vulcan-generic"      % vulcanVersion,

      // Config
      "com.github.pureconfig" %% "pureconfig-core"     % pureconfigVersion,
      "com.github.pureconfig" %% "pureconfig-cats-effect" % pureconfigVersion,

      // Logging
      "org.typelevel"         %% "log4cats-slf4j"      % log4catsVersion,
      "ch.qos.logback"        %  "logback-classic"     % "1.4.11",

      // Testing
      "org.typelevel"         %% "munit-cats-effect-3" % munitCEVersion % Test,
      "org.scalameta"         %% "munit-scalacheck"    % "0.7.29"       % Test
    )
  )

lazy val ingestion = (project in file("modules/ingestion"))
  .dependsOn(common)
  .settings(
    name := "ingestion",
    libraryDependencies ++= Seq(
      "org.http4s"      %% "http4s-ember-server" % http4sVersion,
      "org.http4s"      %% "http4s-dsl"          % http4sVersion,
      "org.http4s"      %% "http4s-circe"        % http4sVersion,
      "com.github.fd4s" %% "fs2-kafka"           % fs2KafkaVersion,
      "com.github.fd4s" %% "fs2-kafka-vulcan"    % fs2KafkaVersion
    )
  )

lazy val processor = (project in file("modules/processor"))
  .dependsOn(common, storage)
  .settings(
    name := "processor",
    libraryDependencies ++= Seq(
      "com.github.fd4s" %% "fs2-kafka"        % fs2KafkaVersion,
      "com.github.fd4s" %% "fs2-kafka-vulcan" % fs2KafkaVersion
    )
  )

lazy val storage = (project in file("modules/storage"))
  .dependsOn(common)
  .settings(
    name := "storage",
    libraryDependencies ++= Seq(
      // Redis
      "dev.profunktor" %% "redis4cats-effects" % redis4catsVersion,
      "dev.profunktor" %% "redis4cats-streams"  % redis4catsVersion,

      // ClickHouse
      "org.tpolecat"   %% "doobie-core"        % doobieVersion,
      "org.tpolecat"   %% "doobie-hikari"      % doobieVersion,
      "com.clickhouse" %  "clickhouse-jdbc"    % "0.4.6" classifier "http"
    )
  )

lazy val api = (project in file("modules/api"))
  .dependsOn(common, storage)
  .settings(
    name := "api",
    libraryDependencies ++= Seq(
      "com.github.ghostdogpr" %% "caliban"            % calibanVersion,
      "com.github.ghostdogpr" %% "caliban-http4s"     % calibanVersion,
      "com.github.ghostdogpr" %% "caliban-cats"       % calibanVersion,
      "org.http4s"            %% "http4s-ember-server" % http4sVersion
    )
  )

// Testing configuration
Test / parallelExecution := false
Test / fork := true
```

### 0.4 Verification Checklist

| Component | Verification Command | Expected Result |
|-----------|---------------------|-----------------|
| Zookeeper | `echo ruok \| nc localhost 2181` | `imok` |
| Kafka | `kafka-broker-api-versions --bootstrap-server localhost:9092` | API versions list |
| Schema Registry | `curl http://localhost:8081/subjects` | `[]` |
| ClickHouse | `curl http://localhost:8123 -d "SELECT 1"` | `1` |
| Redis | `redis-cli PING` | `PONG` |
| sbt | `sbt compile` | `[success]` |

### 0.5 Deliverables

- [ ] All Docker containers running and healthy
- [ ] sbt project compiles without errors
- [ ] Kafka topic `raw-events` created with 3 partitions
- [ ] ClickHouse schema initialized
- [ ] CI pipeline configured (GitHub Actions)
- [ ] Development workflow documented

---

## Phase 1: Ingestion Layer

**Objective:** Build HTTP API that receives events, validates them, and publishes to Kafka.

### 1.1 Domain Model

```scala
// modules/common/src/main/scala/analytics/domain/Event.scala
package analytics.domain

import java.time.Instant
import java.util.UUID

/** Base trait for all analytics events */
sealed trait AnalyticsEvent:
  def eventId: UUID
  def eventType: String
  def timestamp: Instant
  def userId: Option[String]
  def sessionId: String
  def properties: Map[String, String]

object AnalyticsEvent:
  /** Partition key for Kafka - ensures session ordering */
  def partitionKey(event: AnalyticsEvent): String =
    event.sessionId

/** Page view event - user visited a page */
final case class PageView(
  eventId: UUID,
  timestamp: Instant,
  userId: Option[String],
  sessionId: String,
  url: String,
  referrer: Option[String],
  title: Option[String],
  properties: Map[String, String] = Map.empty
) extends AnalyticsEvent:
  val eventType = "page_view"

/** Click event - user clicked an element */
final case class Click(
  eventId: UUID,
  timestamp: Instant,
  userId: Option[String],
  sessionId: String,
  elementId: String,
  elementType: String,
  pageUrl: String,
  properties: Map[String, String] = Map.empty
) extends AnalyticsEvent:
  val eventType = "click"

/** Transaction event - user completed a purchase */
final case class Transaction(
  eventId: UUID,
  timestamp: Instant,
  userId: Option[String],
  sessionId: String,
  orderId: String,
  amount: BigDecimal,
  currency: String,
  items: List[LineItem],
  properties: Map[String, String] = Map.empty
) extends AnalyticsEvent:
  val eventType = "transaction"

final case class LineItem(
  productId: String,
  name: String,
  quantity: Int,
  unitPrice: BigDecimal
)
```

### 1.2 HTTP Routes

```scala
// modules/ingestion/src/main/scala/analytics/ingestion/routes/EventRoutes.scala
package analytics.ingestion.routes

import cats.effect.*
import cats.syntax.all.*
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.circe.*
import io.circe.syntax.*
import analytics.domain.*
import analytics.ingestion.services.*

final class EventRoutes(
  eventService: EventService
) extends Http4sDsl[IO]:

  given EntityDecoder[IO, EventRequest] = jsonOf[IO, EventRequest]
  given EntityDecoder[IO, BatchRequest] = jsonOf[IO, BatchRequest]

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO]:

    // Single event ingestion
    case req @ POST -> Root / "api" / "v1" / "events" =>
      for
        body   <- req.as[EventRequest]
        result <- eventService.ingest(body)
        resp   <- result match
          case Right(eventId) =>
            Accepted(EventResponse(eventId, "accepted").asJson)
          case Left(error) =>
            BadRequest(ErrorResponse(error.message).asJson)
      yield resp

    // Batch event ingestion (up to 1000 events)
    case req @ POST -> Root / "api" / "v1" / "events" / "batch" =>
      for
        body   <- req.as[BatchRequest]
        _      <- IO.raiseWhen(body.events.size > 1000)(
                    new IllegalArgumentException("Batch size exceeds 1000")
                  )
        result <- eventService.ingestBatch(body.events)
        resp   <- Ok(BatchResponse(result.accepted, result.rejected).asJson)
      yield resp

    // Health check
    case GET -> Root / "api" / "v1" / "health" =>
      for
        health <- eventService.healthCheck
        resp   <- if health.isHealthy then Ok(health.asJson)
                  else ServiceUnavailable(health.asJson)
      yield resp
```

### 1.3 Kafka Producer

```scala
// modules/ingestion/src/main/scala/analytics/ingestion/services/KafkaEventProducer.scala
package analytics.ingestion.services

import cats.effect.*
import cats.syntax.all.*
import fs2.kafka.*
import fs2.kafka.vulcan.*
import analytics.domain.*
import analytics.codecs.AvroCodecs.given

trait KafkaEventProducer:
  def send(event: AnalyticsEvent): IO[Unit]
  def sendBatch(events: List[AnalyticsEvent]): IO[Int]

object KafkaEventProducer:

  def make(
    bootstrapServers: String,
    schemaRegistryUrl: String,
    topic: String
  ): Resource[IO, KafkaEventProducer] =

    val avroSettings = AvroSettings(
      SchemaRegistryClientSettings[IO](schemaRegistryUrl)
    )

    val producerSettings = ProducerSettings[IO, String, AnalyticsEvent]
      .withBootstrapServers(bootstrapServers)
      .withAcks(Acks.All)
      .withRetries(3)
      .withEnableIdempotence(true)

    KafkaProducer
      .resource(producerSettings)
      .map: producer =>
        new KafkaEventProducer:

          def send(event: AnalyticsEvent): IO[Unit] =
            val record = ProducerRecord(
              topic,
              AnalyticsEvent.partitionKey(event),
              event
            )
            producer.produceOne(record).flatten.void

          def sendBatch(events: List[AnalyticsEvent]): IO[Int] =
            val records = events.map: event =>
              ProducerRecord(
                topic,
                AnalyticsEvent.partitionKey(event),
                event
              )
            producer
              .produce(fs2.Chunk.from(records))
              .flatten
              .map(_ => events.size)
```

### 1.4 Avro Codecs

```scala
// modules/common/src/main/scala/analytics/codecs/AvroCodecs.scala
package analytics.codecs

import vulcan.*
import vulcan.generic.*
import analytics.domain.*

object AvroCodecs:

  given Codec[LineItem] = Codec.derive

  given Codec[PageView] = Codec.derive

  given Codec[Click] = Codec.derive

  given Codec[Transaction] = Codec.derive

  given Codec[AnalyticsEvent] = Codec.union[AnalyticsEvent]: alt =>
    alt[PageView] |+| alt[Click] |+| alt[Transaction]
```

### 1.5 Deliverables

- [ ] HTTP server running on port 8080
- [ ] POST /api/v1/events returns 202 Accepted
- [ ] POST /api/v1/events/batch handles up to 1000 events
- [ ] Events appear in Kafka topic with correct schema
- [ ] Load test: 100 events/sec with <50ms p99 latency
- [ ] Integration tests with Testcontainers

---

## Phase 2: Stream Processing

**Objective:** Consume events from Kafka, apply windowing, compute aggregations, and emit results.

### 2.1 Consumer Configuration

```scala
// modules/processor/src/main/scala/analytics/processor/streams/EventConsumer.scala
package analytics.processor.streams

import cats.effect.*
import fs2.*
import fs2.kafka.*
import fs2.kafka.vulcan.*
import analytics.domain.*
import analytics.codecs.AvroCodecs.given

object EventConsumer:

  def stream(
    bootstrapServers: String,
    schemaRegistryUrl: String,
    groupId: String,
    topic: String
  ): Stream[IO, CommittableConsumerRecord[IO, String, AnalyticsEvent]] =

    val avroSettings = AvroSettings(
      SchemaRegistryClientSettings[IO](schemaRegistryUrl)
    )

    val consumerSettings = ConsumerSettings[IO, String, AnalyticsEvent]
      .withBootstrapServers(bootstrapServers)
      .withGroupId(groupId)
      .withAutoOffsetReset(AutoOffsetReset.Earliest)
      .withEnableAutoCommit(false) // Manual commits for exactly-once

    KafkaConsumer
      .stream(consumerSettings)
      .subscribeTo(topic)
      .records
```

### 2.2 Windowing Implementation

```scala
// modules/processor/src/main/scala/analytics/processor/windows/TumblingWindow.scala
package analytics.processor.windows

import cats.effect.*
import cats.effect.std.Queue
import cats.syntax.all.*
import fs2.*
import java.time.{Instant, Duration}
import analytics.domain.*

/** Tumbling window that emits aggregates at fixed intervals */
object TumblingWindow:

  final case class WindowState[A](
    windowStart: Instant,
    windowEnd: Instant,
    events: Vector[A]
  )

  /**
   * Groups events into fixed-duration windows.
   * Events are assigned to windows based on their timestamp.
   * Windows are emitted when they close (based on watermark).
   */
  def apply[A](
    windowDuration: Duration,
    allowedLateness: Duration = Duration.ZERO
  )(
    extractTimestamp: A => Instant
  ): Pipe[IO, A, (Instant, Vector[A])] =

    def windowFor(timestamp: Instant): Instant =
      val epochMillis = timestamp.toEpochMilli
      val windowMillis = windowDuration.toMillis
      Instant.ofEpochMilli((epochMillis / windowMillis) * windowMillis)

    stream =>
      Stream.eval(Ref.of[IO, Map[Instant, Vector[A]]](Map.empty)).flatMap: stateRef =>
        Stream.eval(Ref.of[IO, Instant](Instant.EPOCH)).flatMap: watermarkRef =>

          stream.evalMap: event =>
            val eventTime = extractTimestamp(event)
            val windowStart = windowFor(eventTime)

            for
              // Update state
              _ <- stateRef.update: state =>
                state.updatedWith(windowStart):
                  case Some(events) => Some(events :+ event)
                  case None         => Some(Vector(event))

              // Update watermark (max event time seen)
              _ <- watermarkRef.update(w => if eventTime.isAfter(w) then eventTime else w)

              // Get current watermark
              watermark <- watermarkRef.get

              // Find windows that should be emitted
              state <- stateRef.get
              closedWindows = state.filter: (start, _) =>
                val windowEnd = start.plus(windowDuration)
                watermark.isAfter(windowEnd.plus(allowedLateness))

              // Remove closed windows from state
              _ <- stateRef.update(_ -- closedWindows.keys)

            yield closedWindows.toList

          .flatMap(Stream.emits)
```

### 2.3 Aggregation Pipeline

```scala
// modules/processor/src/main/scala/analytics/processor/aggregations/MetricAggregator.scala
package analytics.processor.aggregations

import cats.effect.*
import cats.syntax.all.*
import fs2.*
import java.time.Instant
import analytics.domain.*

/** Computed metrics for a time window */
final case class WindowMetrics(
  windowStart: Instant,
  windowEnd: Instant,
  eventType: String,
  count: Long,
  uniqueUsers: Long,
  uniqueSessions: Long,
  // For transactions
  totalRevenue: Option[BigDecimal],
  avgOrderValue: Option[BigDecimal]
)

object MetricAggregator:

  /** Aggregate events within a window by event type */
  def aggregate(
    windowStart: Instant,
    windowEnd: Instant,
    events: Vector[AnalyticsEvent]
  ): List[WindowMetrics] =

    events
      .groupBy(_.eventType)
      .map: (eventType, typeEvents) =>
        val uniqueUsers = typeEvents.flatMap(_.userId).distinct.size
        val uniqueSessions = typeEvents.map(_.sessionId).distinct.size

        val (revenue, aov) = eventType match
          case "transaction" =>
            val transactions = typeEvents.collect:
              case t: Transaction => t.amount
            val total = transactions.sum
            val avg = if transactions.nonEmpty
                      then Some(total / transactions.size)
                      else None
            (Some(total), avg)
          case _ => (None, None)

        WindowMetrics(
          windowStart = windowStart,
          windowEnd = windowEnd,
          eventType = eventType,
          count = typeEvents.size,
          uniqueUsers = uniqueUsers,
          uniqueSessions = uniqueSessions,
          totalRevenue = revenue,
          avgOrderValue = aov
        )
      .toList
```

### 2.4 Processing Topology

```scala
// modules/processor/src/main/scala/analytics/processor/ProcessingPipeline.scala
package analytics.processor

import cats.effect.*
import cats.syntax.all.*
import fs2.*
import fs2.kafka.*
import java.time.Duration
import analytics.domain.*
import analytics.processor.streams.*
import analytics.processor.windows.*
import analytics.processor.aggregations.*
import analytics.storage.clickhouse.ClickHouseClient
import analytics.storage.redis.RedisClient

object ProcessingPipeline:

  def run(
    kafka: KafkaConfig,
    clickhouse: ClickHouseClient,
    redis: RedisClient
  ): Stream[IO, Unit] =

    EventConsumer
      .stream(kafka.bootstrapServers, kafka.schemaRegistry, kafka.groupId, kafka.topic)
      .map(_.record.value)
      .through(TumblingWindow(Duration.ofMinutes(1))(_.timestamp))
      .evalMap: (windowStart, events) =>
        val windowEnd = windowStart.plus(Duration.ofMinutes(1))
        val metrics = MetricAggregator.aggregate(windowStart, windowEnd, events)

        // Parallel writes to storage
        (
          clickhouse.insertMetrics(metrics),
          clickhouse.insertRawEvents(events.toList),
          redis.updateRealTimeCounters(metrics),
          redis.updateLeaderboards(metrics)
        ).parTupled.void
      .handleErrorWith: error =>
        Stream.eval(IO.println(s"Processing error: $error")) >>
        Stream.sleep[IO](Duration.ofSeconds(5).toScala) >>
        run(kafka, clickhouse, redis) // Restart on failure
```

### 2.5 Deliverables

- [ ] Consumer processes events from Kafka
- [ ] 1-minute tumbling windows emit correctly
- [ ] Aggregations computed for each event type
- [ ] Backpressure handling verified (slow consumer test)
- [ ] Metrics visible in logs before storage integration
- [ ] Unit tests for windowing logic with fixed clocks

---

## Phase 3: Storage Layer

**Objective:** Persist raw events and aggregates to ClickHouse, maintain real-time state in Redis.

### 3.1 ClickHouse Schema

```sql
-- docker/clickhouse/init/01_schema.sql

-- Database
CREATE DATABASE IF NOT EXISTS analytics;

-- Raw events table (append-only, TTL 30 days)
CREATE TABLE IF NOT EXISTS analytics.events (
    event_id UUID,
    event_type LowCardinality(String),
    timestamp DateTime64(3),
    user_id Nullable(String),
    session_id String,
    url Nullable(String),
    referrer Nullable(String),
    element_id Nullable(String),
    order_id Nullable(String),
    amount Nullable(Decimal64(4)),
    currency Nullable(LowCardinality(String)),
    properties String DEFAULT '{}',

    -- Materialized columns for common query patterns
    date Date MATERIALIZED toDate(timestamp),
    hour DateTime MATERIALIZED toStartOfHour(timestamp)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (event_type, timestamp, event_id)
TTL timestamp + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- 1-minute aggregates
CREATE TABLE IF NOT EXISTS analytics.metrics_1m (
    window_start DateTime,
    window_end DateTime,
    event_type LowCardinality(String),
    count UInt64,
    unique_users UInt64,
    unique_sessions UInt64,
    total_revenue Nullable(Decimal64(4)),
    avg_order_value Nullable(Decimal64(4))
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (event_type, window_start)
SETTINGS index_granularity = 8192;

-- Hourly rollup (materialized view)
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.metrics_1h
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (event_type, window_start)
AS SELECT
    toStartOfHour(window_start) AS window_start,
    toStartOfHour(window_end) AS window_end,
    event_type,
    sum(count) AS count,
    max(unique_users) AS unique_users,
    max(unique_sessions) AS unique_sessions,
    sum(total_revenue) AS total_revenue,
    avg(avg_order_value) AS avg_order_value
FROM analytics.metrics_1m
GROUP BY window_start, window_end, event_type;

-- Daily rollup
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.metrics_1d
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (event_type, window_start)
AS SELECT
    toStartOfDay(window_start) AS window_start,
    toStartOfDay(window_end) AS window_end,
    event_type,
    sum(count) AS count,
    max(unique_users) AS unique_users,
    max(unique_sessions) AS unique_sessions,
    sum(total_revenue) AS total_revenue,
    avg(avg_order_value) AS avg_order_value
FROM analytics.metrics_1m
GROUP BY window_start, window_end, event_type;
```

### 3.2 ClickHouse Client

```scala
// modules/storage/src/main/scala/analytics/storage/clickhouse/ClickHouseClient.scala
package analytics.storage.clickhouse

import cats.effect.*
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.hikari.HikariTransactor
import analytics.domain.*
import analytics.processor.aggregations.WindowMetrics

trait ClickHouseClient:
  def insertRawEvents(events: List[AnalyticsEvent]): IO[Int]
  def insertMetrics(metrics: List[WindowMetrics]): IO[Int]
  def queryTimeseries(query: TimeseriesQuery): IO[List[TimeseriesPoint]]
  def queryTopK(query: TopKQuery): IO[List[RankedItem]]

object ClickHouseClient:

  def make(jdbcUrl: String): Resource[IO, ClickHouseClient] =
    HikariTransactor.newHikariTransactor[IO](
      driverClassName = "com.clickhouse.jdbc.ClickHouseDriver",
      url = jdbcUrl,
      user = "default",
      pass = "",
      connectEC = ExecutionContext.global
    ).map: xa =>
      new ClickHouseClientImpl(xa)

private class ClickHouseClientImpl(xa: Transactor[IO]) extends ClickHouseClient:

  def insertRawEvents(events: List[AnalyticsEvent]): IO[Int] =
    val sql = """
      INSERT INTO analytics.events
      (event_id, event_type, timestamp, user_id, session_id, url,
       referrer, element_id, order_id, amount, currency)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

    Update[(java.util.UUID, String, java.time.Instant, Option[String],
            String, Option[String], Option[String], Option[String],
            Option[String], Option[BigDecimal], Option[String])](sql)
      .updateMany(events.map(eventToTuple))
      .transact(xa)

  def insertMetrics(metrics: List[WindowMetrics]): IO[Int] =
    val sql = """
      INSERT INTO analytics.metrics_1m
      (window_start, window_end, event_type, count, unique_users,
       unique_sessions, total_revenue, avg_order_value)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """

    Update[(java.time.Instant, java.time.Instant, String, Long, Long,
            Long, Option[BigDecimal], Option[BigDecimal])](sql)
      .updateMany(metrics.map(m =>
        (m.windowStart, m.windowEnd, m.eventType, m.count, m.uniqueUsers,
         m.uniqueSessions, m.totalRevenue, m.avgOrderValue)))
      .transact(xa)

  def queryTimeseries(query: TimeseriesQuery): IO[List[TimeseriesPoint]] =
    val table = query.granularity match
      case Granularity.Minute => "metrics_1m"
      case Granularity.Hour   => "metrics_1h"
      case Granularity.Day    => "metrics_1d"

    sql"""
      SELECT window_start, event_type, count, unique_users, total_revenue
      FROM analytics.#$table
      WHERE window_start >= ${query.start}
        AND window_start < ${query.end}
        AND event_type = ${query.eventType}
      ORDER BY window_start
    """.query[TimeseriesPoint].to[List].transact(xa)

  def queryTopK(query: TopKQuery): IO[List[RankedItem]] =
    sql"""
      SELECT ${query.dimension}, sum(count) as total
      FROM analytics.metrics_1m
      WHERE window_start >= ${query.start}
        AND window_start < ${query.end}
      GROUP BY ${query.dimension}
      ORDER BY total DESC
      LIMIT ${query.k}
    """.query[RankedItem].to[List].transact(xa)

  private def eventToTuple(e: AnalyticsEvent) = e match
    case p: PageView =>
      (p.eventId, p.eventType, p.timestamp, p.userId, p.sessionId,
       Some(p.url), p.referrer, None, None, None, None)
    case c: Click =>
      (c.eventId, c.eventType, c.timestamp, c.userId, c.sessionId,
       Some(c.pageUrl), None, Some(c.elementId), None, None, None)
    case t: Transaction =>
      (t.eventId, t.eventType, t.timestamp, t.userId, t.sessionId,
       None, None, None, Some(t.orderId), Some(t.amount), Some(t.currency))
```

### 3.3 Redis Client

```scala
// modules/storage/src/main/scala/analytics/storage/redis/RedisClient.scala
package analytics.storage.redis

import cats.effect.*
import cats.syntax.all.*
import dev.profunktor.redis4cats.*
import dev.profunktor.redis4cats.effect.Log.Stdout.given
import analytics.processor.aggregations.WindowMetrics

trait RedisClient:
  def updateRealTimeCounters(metrics: List[WindowMetrics]): IO[Unit]
  def updateLeaderboards(metrics: List[WindowMetrics]): IO[Unit]
  def getRealTimeCount(eventType: String): IO[Long]
  def getLeaderboard(metric: String, limit: Int): IO[List[(String, Double)]]

object RedisClient:

  def make(redisUri: String): Resource[IO, RedisClient] =
    Redis[IO].utf8(redisUri).map(new RedisClientImpl(_))

private class RedisClientImpl(redis: RedisCommands[IO, String, String])
    extends RedisClient:

  def updateRealTimeCounters(metrics: List[WindowMetrics]): IO[Unit] =
    metrics.traverse_: m =>
      val key = s"rt:counter:${m.eventType}"
      redis.incrBy(key, m.count) *>
      redis.expire(key, 3600.seconds) // 1 hour TTL

  def updateLeaderboards(metrics: List[WindowMetrics]): IO[Unit] =
    metrics.traverse_: m =>
      m.totalRevenue.traverse_: revenue =>
        val key = s"leaderboard:revenue:${m.windowStart.toEpochMilli / 3600000}"
        redis.zIncrBy(key, revenue.toDouble, m.eventType)

  def getRealTimeCount(eventType: String): IO[Long] =
    redis.get(s"rt:counter:$eventType").map(_.flatMap(_.toLongOption).getOrElse(0L))

  def getLeaderboard(metric: String, limit: Int): IO[List[(String, Double)]] =
    val key = s"leaderboard:$metric:${System.currentTimeMillis / 3600000}"
    redis.zRevRangeWithScores(key, 0, limit - 1).map(_.toList)
```

### 3.4 Deliverables

- [ ] ClickHouse schema deployed via init scripts
- [ ] Raw events inserted and queryable
- [ ] Aggregates inserted with automatic rollups working
- [ ] Redis counters updating in real-time
- [ ] Leaderboards computing correctly
- [ ] Query latency <100ms for ClickHouse, <10ms for Redis

---

## Phase 4: GraphQL API

**Objective:** Expose analytics data through type-safe GraphQL with subscriptions.

### 4.1 Schema Definition

```scala
// modules/api/src/main/scala/analytics/api/schema/Schema.scala
package analytics.api.schema

import caliban.*
import caliban.schema.*
import caliban.schema.Annotations.*
import java.time.Instant

// Input types
@GQLDescription("Time range for queries")
case class TimeRange(
  start: Instant,
  end: Instant
)

@GQLDescription("Filter condition")
case class Filter(
  field: String,
  operator: FilterOp,
  value: String
)

enum FilterOp:
  case Eq, Ne, Gt, Gte, Lt, Lte, Contains

enum Granularity:
  case Minute, Hour, Day

// Output types
case class TimeseriesPoint(
  timestamp: Instant,
  value: Double,
  dimensions: Map[String, String]
)

case class TimeseriesResult(
  metric: String,
  granularity: Granularity,
  points: List[TimeseriesPoint]
)

case class RankedItem(
  rank: Int,
  dimension: String,
  value: Double
)

case class FunnelStep(
  step: String,
  count: Long,
  conversionRate: Double
)

case class FunnelResult(
  steps: List[FunnelStep],
  overallConversion: Double
)

case class MetricSnapshot(
  timestamp: Instant,
  metrics: Map[String, Double]
)

case class Alert(
  id: String,
  metric: String,
  condition: String,
  currentValue: Double,
  threshold: Double,
  severity: AlertSeverity,
  timestamp: Instant
)

enum AlertSeverity:
  case Info, Warning, Critical
```

### 4.2 Resolvers

```scala
// modules/api/src/main/scala/analytics/api/resolvers/Resolvers.scala
package analytics.api.resolvers

import cats.effect.*
import caliban.*
import caliban.schema.*
import zio.stream.ZStream
import analytics.api.schema.*
import analytics.storage.clickhouse.ClickHouseClient
import analytics.storage.redis.RedisClient

case class Queries(
  timeseries: TimeseriesArgs => IO[TimeseriesResult],
  topK: TopKArgs => IO[List[RankedItem]],
  funnel: FunnelArgs => IO[FunnelResult],
  realTimeCount: RealTimeCountArgs => IO[Long]
)

case class TimeseriesArgs(
  metric: String,
  timeRange: TimeRange,
  granularity: Granularity,
  filters: Option[List[Filter]],
  groupBy: Option[List[String]]
)

case class TopKArgs(
  metric: String,
  dimension: String,
  k: Int,
  timeRange: TimeRange
)

case class FunnelArgs(
  steps: List[String],
  timeRange: TimeRange
)

case class RealTimeCountArgs(
  eventType: String
)

case class Subscriptions(
  liveMetrics: LiveMetricsArgs => ZStream[Any, Throwable, MetricSnapshot],
  alerts: AlertsArgs => ZStream[Any, Throwable, Alert]
)

case class LiveMetricsArgs(
  metrics: List[String],
  intervalMs: Int
)

case class AlertsArgs(
  conditions: List[AlertCondition]
)

case class AlertCondition(
  metric: String,
  operator: FilterOp,
  threshold: Double
)

object Resolvers:

  def make(
    clickhouse: ClickHouseClient,
    redis: RedisClient
  ): (Queries, Subscriptions) =

    val queries = Queries(
      timeseries = args =>
        clickhouse.queryTimeseries(
          TimeseriesQuery(
            args.metric,
            args.timeRange.start,
            args.timeRange.end,
            args.granularity
          )
        ).map(points => TimeseriesResult(args.metric, args.granularity, points)),

      topK = args =>
        clickhouse.queryTopK(
          TopKQuery(args.dimension, args.timeRange.start, args.timeRange.end, args.k)
        ),

      funnel = args =>
        computeFunnel(clickhouse, args),

      realTimeCount = args =>
        redis.getRealTimeCount(args.eventType)
    )

    val subscriptions = Subscriptions(
      liveMetrics = args =>
        ZStream
          .tick(args.intervalMs.millis)
          .mapZIO(_ =>
            ZIO.foreach(args.metrics)(m => redis.getRealTimeCount(m).map(m -> _))
          )
          .map(metrics => MetricSnapshot(Instant.now, metrics.toMap)),

      alerts = args =>
        ZStream
          .tick(1.second)
          .mapZIO(_ => checkAlertConditions(redis, args.conditions))
          .collect { case Some(alert) => alert }
    )

    (queries, subscriptions)
```

### 4.3 Server Setup

```scala
// modules/api/src/main/scala/analytics/api/Main.scala
package analytics.api

import cats.effect.*
import caliban.*
import caliban.interop.cats.*
import caliban.Http4sAdapter
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import com.comcast.ip4s.*
import analytics.api.schema.*
import analytics.api.resolvers.*
import analytics.storage.clickhouse.ClickHouseClient
import analytics.storage.redis.RedisClient

object Main extends IOApp.Simple:

  def run: IO[Unit] =
    (
      ClickHouseClient.make("jdbc:clickhouse://localhost:8123/analytics"),
      RedisClient.make("redis://localhost:6379")
    ).tupled.use: (clickhouse, redis) =>

      val (queries, subscriptions) = Resolvers.make(clickhouse, redis)

      val api = graphQL(RootResolver(queries, None, subscriptions))

      for
        interpreter <- api.interpreterAsync[IO]

        routes = Router(
          "/graphql"    -> Http4sAdapter.makeHttpServiceF(interpreter),
          "/ws/graphql" -> Http4sAdapter.makeWebSocketServiceF(interpreter),
          "/graphiql"   -> GraphiQLRoutes.routes
        )

        _ <- EmberServerBuilder
          .default[IO]
          .withHost(host"0.0.0.0")
          .withPort(port"8081")
          .withHttpApp(routes.orNotFound)
          .build
          .useForever
      yield ()
```

### 4.4 Deliverables

- [ ] GraphQL Playground accessible at /graphiql
- [ ] `timeseries` query returns correct data
- [ ] `topK` query returns ranked results
- [ ] WebSocket subscriptions emit live updates
- [ ] Query router directs to Redis/ClickHouse appropriately
- [ ] Response caching with Caffeine

---

## Phase 5: Dashboard and Polish

**Objective:** Build visualization layer and production-ready infrastructure.

### 5.1 Dashboard Components

```typescript
// dashboard/src/components/LiveCounter.tsx
import { useSubscription, gql } from '@apollo/client';

const LIVE_METRICS = gql`
  subscription LiveMetrics($metrics: [String!]!, $intervalMs: Int!) {
    liveMetrics(metrics: $metrics, intervalMs: $intervalMs) {
      timestamp
      metrics
    }
  }
`;

export function LiveCounter({ metric }: { metric: string }) {
  const { data } = useSubscription(LIVE_METRICS, {
    variables: { metrics: [metric], intervalMs: 1000 }
  });

  const value = data?.liveMetrics?.metrics?.[metric] ?? 0;

  return (
    <div className="live-counter">
      <span className="value">{value.toLocaleString()}</span>
      <span className="label">{metric}</span>
    </div>
  );
}
```

### 5.2 Observability

```yaml
# docker/prometheus/prometheus.yml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'ingestion'
    static_configs:
      - targets: ['host.docker.internal:8080']
    metrics_path: '/metrics'

  - job_name: 'processor'
    static_configs:
      - targets: ['host.docker.internal:8082']

  - job_name: 'api'
    static_configs:
      - targets: ['host.docker.internal:8081']

  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:9092']

  - job_name: 'clickhouse'
    static_configs:
      - targets: ['clickhouse:8123']
```

### 5.3 Load Testing

```javascript
// load-test/scenarios/sustained.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { randomString } from 'https://jslib.k6.io/k6-utils/1.2.0/index.js';

export const options = {
  stages: [
    { duration: '1m', target: 100 },  // Ramp to 100 RPS
    { duration: '10m', target: 100 }, // Sustain 100 RPS
    { duration: '1m', target: 0 },    // Ramp down
  ],
  thresholds: {
    http_req_duration: ['p(99)<50'], // 99th percentile < 50ms
    http_req_failed: ['rate<0.01'],   // Error rate < 1%
  },
};

export default function () {
  const event = {
    eventType: 'page_view',
    timestamp: new Date().toISOString(),
    sessionId: randomString(16),
    url: '/home',
    userAgent: 'k6-load-test'
  };

  const res = http.post(
    'http://localhost:8080/api/v1/events',
    JSON.stringify(event),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(res, {
    'status is 202': (r) => r.status === 202,
  });
}
```

### 5.4 Deliverables

- [ ] Dashboard displays live metrics
- [ ] Time series charts with zoom/pan
- [ ] Top-K leaderboards with sparklines
- [ ] Alert panel with severity indicators
- [ ] Grafana dashboards for infrastructure
- [ ] Load test passes: 100 RPS, <50ms p99, 1 hour sustained
- [ ] Documentation complete (README, API docs, runbook)

---

## Cross-Cutting Concerns

### Error Handling Strategy

```scala
// Structured error types
sealed trait AnalyticsError extends Exception
case class ValidationError(field: String, message: String) extends AnalyticsError
case class KafkaError(cause: Throwable) extends AnalyticsError
case class StorageError(store: String, cause: Throwable) extends AnalyticsError
case class QueryError(query: String, cause: Throwable) extends AnalyticsError

// Error recovery patterns
def withRetry[A](
  action: IO[A],
  maxRetries: Int = 3,
  backoff: FiniteDuration = 1.second
): IO[A] =
  action.handleErrorWith: error =>
    if maxRetries > 0 then
      IO.sleep(backoff) >> withRetry(action, maxRetries - 1, backoff * 2)
    else
      IO.raiseError(error)
```

### Configuration Management

```scala
// modules/common/src/main/scala/analytics/config/AppConfig.scala
package analytics.config

import pureconfig.*
import pureconfig.generic.derivation.default.*

case class AppConfig(
  kafka: KafkaConfig,
  clickhouse: ClickHouseConfig,
  redis: RedisConfig,
  http: HttpConfig
) derives ConfigReader

case class KafkaConfig(
  bootstrapServers: String,
  schemaRegistry: String,
  topic: String,
  groupId: String
) derives ConfigReader

case class ClickHouseConfig(
  jdbcUrl: String,
  database: String
) derives ConfigReader

case class RedisConfig(
  uri: String
) derives ConfigReader

case class HttpConfig(
  host: String,
  port: Int
) derives ConfigReader
```

### Metrics Collection

```scala
// Prometheus metrics for observability
object Metrics:
  val eventsIngested = Counter
    .build()
    .name("events_ingested_total")
    .help("Total events ingested")
    .labelNames("event_type")
    .register()

  val processingLatency = Histogram
    .build()
    .name("processing_latency_seconds")
    .help("Event processing latency")
    .buckets(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0)
    .register()

  val kafkaLag = Gauge
    .build()
    .name("kafka_consumer_lag")
    .help("Kafka consumer lag")
    .labelNames("partition")
    .register()
```

---

## Testing Strategy

### Test Categories

| Category | Scope | Tools | Run Time |
|----------|-------|-------|----------|
| Unit | Single function/class | munit, scalacheck | <1 min |
| Integration | Component + dependencies | Testcontainers | <5 min |
| E2E | Full pipeline | Docker Compose, k6 | <10 min |
| Load | Performance | k6 | 1 hour |

### Key Test Cases

1. **Codec Roundtrip**: `∀ event: decode(encode(event)) == event`
2. **Window Correctness**: Events assigned to correct windows
3. **Aggregation Accuracy**: Manual calculation matches computed
4. **Late Event Handling**: Events arriving after window close
5. **Backpressure**: Slow consumer doesn't lose messages
6. **Query Routing**: Redis vs ClickHouse selection
7. **Subscription Updates**: WebSocket receives live data

---

## Risk Mitigation

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| FS2 learning curve | High | Medium | Dedicate first week to FS2 fundamentals |
| ClickHouse schema issues | Medium | High | Start simple, iterate; read MergeTree docs |
| Exactly-once complexity | High | High | Start with at-least-once + idempotency keys |
| WebSocket edge cases | Medium | Medium | Use established http4s patterns |
| Scope creep | High | Medium | Hard limit: 3 event types, 5 metrics initially |
| Docker networking | Medium | Low | Use host networking for development |

---

## Success Criteria

### Minimum Viable Product (MVP)

- [ ] Ingest 100 events/second via HTTP
- [ ] Process events through 1-minute windows
- [ ] Store in ClickHouse with working rollups
- [ ] Query via GraphQL with <100ms latency
- [ ] Live dashboard showing real-time counters

### Production Ready

- [ ] Sustained 100 RPS for 1 hour
- [ ] <50ms p99 ingestion latency
- [ ] <100ms p99 query latency
- [ ] Zero message loss under normal operation
- [ ] Graceful degradation under overload
- [ ] Comprehensive monitoring and alerting
- [ ] Documented runbook for operations

---

## Next Steps

1. **Day 1**: Set up Docker environment, verify all services healthy
2. **Day 2-3**: Implement domain model and JSON/Avro codecs
3. **Day 4-7**: Build ingestion HTTP API with Kafka producer
4. **Week 2**: Stream processing with FS2
5. **Week 3**: Storage layer integration
6. **Week 4**: GraphQL API
7. **Week 5**: Dashboard
8. **Week 6**: Polish, testing, documentation

---

*This implementation plan is designed to be executable by any developer with Scala experience. Each phase builds on the previous, with clear deliverables and verification criteria.*
