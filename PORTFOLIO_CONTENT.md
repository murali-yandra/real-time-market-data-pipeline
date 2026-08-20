# FINNHUB STREAMING DATA PIPELINE
## Portfolio Content for CMS Dashboard

---

## 1. PROJECT CARD

**Title:** Finnhub Streaming Data Pipeline

**Short Description:** 
Built a real-time streaming pipeline that ingests live stock market data from Finnhub, processes it with Spark, and visualizes it in Grafana. Started out of curiosity about how production data pipelines actually work, and became a full-stack data engineering learning experience.

**Tech Stack:** 
`Python • Apache Kafka • Apache Spark • Cassandra • Grafana • Docker • Kubernetes • Scala`

---

## 2. PROJECT HERO

**Project Title:** Finnhub Streaming Data Pipeline

**Subtitle:** 
A real-time data pipeline that takes stock market trades from the wire and surfaces them in a live dashboard.

**One-liner / Playful Hook:**
"The part of building data pipelines nobody talks about: getting it to actually fail gracefully at scale."

---

## 3. PROJECT STORY

I wanted to understand how production data pipelines actually work, not just the theory. So I built a complete streaming pipeline end-to-end using real stock market data, on my own time, because that's the kind of thing I actually enjoy digging into.

The idea was straightforward: connect to live market data, process it at scale, and surface it in real-time. What made it interesting was orchestrating all the moving pieces—and making sure they actually talked to each other.

I started with a Python producer that pulls trades from the Finnhub websocket. The data flows into Kafka, which acts as a buffer so things don't fall apart if the processor lags. Then Spark takes over—it transforms the raw trades, calculates running aggregates over time windows, and writes everything to Cassandra. Finally, Grafana pulls from Cassandra and shows you what's happening in the market, updated every 500ms.

On the surface, that's just "ingest, process, store, visualize." But getting there meant thinking through how to handle schema evolution, backpressure, exactly-once semantics, stateful transformations, and keeping everything synchronized across containers.

---

## 4. HOW IT WORKS

The pipeline is designed in layers, each handling a specific part of the data journey.

**Data Ingestion** happens in Python. FinnhubProducer connects to Finnhub's websocket and subscribes to stock symbols. It encodes incoming trades into Avro format (so schema changes don't break downstream services) and pushes them to Kafka. It also has a mock mode—if you don't have an API token, it generates synthetic trades instead. Useful for testing without burning API quota.

**Kafka** sits in the middle as the message broker. It decouples the producer from the consumer, which means if Spark needs to catch up or gets restarted, you don't lose trades.

**Spark Structured Streaming** does the actual transformation work. It reads from Kafka, deserializes the Avro data, and runs two separate queries:
- The first one continuously transforms raw trades into a proper schema and writes them to Cassandra
- The second one calculates aggregates (running averages of price × volume over 15-second windows) and updates Cassandra every 5 seconds

**Cassandra** stores both the raw trades and the aggregates. It's designed to handle time-series data well, and it scales horizontally—important for a system that's supposed to handle real market velocity.

**Grafana** connects to Cassandra and pulls whatever queries you define, refreshing every 500ms. It's the front-end view of everything happening in the pipeline.

**Orchestration** happens through Docker and Kubernetes. Everything runs in containers, and Terraform manages the Kubernetes infrastructure. You can run the whole thing locally with docker-compose (no Kubernetes needed), or deploy it on a real cluster if you want.

---

## 5. TECHNICAL HIGHLIGHTS

**Schema-First Data Flow** — The entire pipeline uses Avro schemas for data serialization. This means you can evolve your schema without breaking consumers downstream. It's a small detail that matters a lot at scale.

**Dual Spark Queries** — The pipeline runs two independent Spark Structured Streaming queries simultaneously. One handles raw trades; the other does stateful aggregations with watermarking. Coordinating these while writing to the same database required careful thinking around batch sizes and trigger frequencies.

**Time-Series Architecture** — Cassandra is configured for time-series workloads with proper partitioning by symbol and timestamp. This makes range queries fast and keeps data organized for analytics.

**Mock Mode** — The producer can generate synthetic market data that matches the real Finnhub schema. This makes it easy to test the entire pipeline without needing API credentials or burning through rate limits.

**Multi-Layer Deployment** — The same application stack runs in three different ways: local docker-compose, Minikube with Terraform, or any Kubernetes cluster (AWS, GCP, Azure). Infrastructure as code makes switching between them straightforward.

---

## 6. INTERESTING / DIFFICULT PART

The trickiest part wasn't any single technology—it was coordinating between them. 

When the producer publishes a trade at timestamp T, by the time it's deserialized by Spark, transformed, and written to Cassandra, several milliseconds have passed. And if Spark has multiple partitions processing in parallel, messages can arrive out-of-order. Watermarking helps with this, but you have to think through what "late" actually means for your use case.

Then there's backpressure. If Spark can't keep up with Kafka, what happens? Kafka buffers the data, but if the buffer fills, the producer needs to know to slow down or retry. If Cassandra gets slow, Spark's write batches queue up. You have to think about these cascades.

The other part was debugging at scale. When something goes wrong in production, you can't just attach a debugger. You need good logging, metrics, and the ability to replay data. With Kafka topic retention and Cassandra, you have that—but only if you designed for it from the start.

---

## 7. WHAT I LEARNED

The biggest thing: **the difference between a pipeline that works and a pipeline that fails gracefully.**

Getting data to flow from A to B is easy. Getting it to flow from A to B while handling failures, maintaining order, and not losing data? That's where the complexity lives. It's why stream processing is hard, and why architecture decisions early on matter so much.

I also learned that **operational visibility is not optional**. Real-time systems need real-time monitoring. Grafana isn't just for visualizing business metrics—it's how you know your pipeline is healthy. You need to see producer lag, processing latency, Cassandra write times, and error rates.

And finally: **choice of tools matters less than understanding the tradeoffs.** I could've used different message brokers, different stream processors, different databases. What mattered was understanding why I picked what I did, and what problems each choice solved (and created).

---

## 8. SHORT CLOSING

This project started out of plain curiosity about how data actually moves through production systems, and what it takes to keep it moving. It turned into one of the more useful things I've built for myself, precisely because nobody assigned it—I got to chase the parts that actually mattered.

Would I build it the same way again? Probably not everywhere. The full Kubernetes setup is overkill for many use cases—docker-compose handles 80% of the learning with 20% of the complexity. But that's kind of the point. You learn by building, breaking things, and rebuilding better.

---

## 9. TECHNOLOGY TAGS

- Apache Spark (Structured Streaming)
- Apache Kafka
- Cassandra
- Python
- Scala
- Avro
- Grafana
- Docker
- Kubernetes
- Terraform
- Helm
- WebSocket APIs
- Time-Series Data
- Stream Processing
- Data Orchestration

---

## ADDITIONAL METADATA FOR CMS

**Project Status:** Complete / Production-Ready Personal Project

**GitHub Link:** https://github.com/yandramurali437/finnhub-streaming-data-pipeline-main

**Live Demo:** Local docker-compose demo included

**Key Takeaway:** Understanding how data pipelines handle scale, failure, and real-time constraints.

**Difficulty Level:** Intermediate to Advanced

**Time to Complete:** 3-4 months (self-paced, alongside other work)

**Learning Focus Areas:**
- Stream Processing Architecture
- Message-Driven Systems
- NoSQL Database Design
- Container Orchestration
- Infrastructure as Code
- Real-Time Data Visualization
- Operational Monitoring

---

## OPTIONAL SHORT VERSIONS FOR DIFFERENT CONTEXTS

### LinkedIn / Short Social Version:
Built a real-time stock market data pipeline out of curiosity about how these systems actually work in production. Python producer → Kafka → Spark Structured Streaming → Cassandra → Grafana. The fun part was making it actually reliable. Full docker-compose demo included so you can spin it up locally without Kubernetes.

### Twitter-length:
Real-time market data pipeline: Finnhub websocket → Python/Kafka → Spark streaming → Cassandra → Grafana. Fork it and run `docker-compose up` to see live market data in your own dashboard. Built for the love of production-grade engineering.

### Email / Portfolio Summary:
I built an end-to-end real-time data pipeline that processes live stock market data at scale. It demonstrates stream processing with Spark, message brokers with Kafka, time-series storage with Cassandra, and orchestration with Kubernetes. The whole thing runs locally with docker-compose, but also scales to production deployments. What was interesting wasn't any single technology—it was coordinating between all of them and thinking through failure modes.
