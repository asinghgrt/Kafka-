# Kafka Learning Project

A practical hands-on project to learn Apache Kafka by building real streaming applications.

## What is Kafka?

Kafka is a distributed event streaming platform for real-time data pipelines. It enables producers to send events to topics, which consumers read and process.

## Setup

### Prerequisites
- Java 11+
- Docker & Docker Compose (optional but recommended)
- Python 3.8+ or Node.js 14+

### Quick Start with Docker

```yaml
# docker-compose.yml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

Start Kafka:
```bash
docker-compose up -d
```

## Basic Commands

```bash
# Create topic
kafka-topics.sh --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# List topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Produce messages
kafka-console-producer.sh --topic my-topic --bootstrap-server localhost:9092

# Consume messages
kafka-console-consumer.sh --topic my-topic --bootstrap-server localhost:9092 --from-beginning
```

## Core Concepts

- **Topic**: A stream of events (like a log)
- **Partition**: Topics are divided into partitions for scalability
- **Producer**: Sends events to a topic
- **Consumer**: Reads events from a topic
- **Consumer Group**: Multiple consumers process partitions in parallel

## Python Producer Example

```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
producer.send('orders', value=json.dumps({'order_id': 1, 'amount': 99.99}).encode())
producer.close()
```

## Python Consumer Example

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer('orders', bootstrap_servers=['localhost:9092'],
                         value_deserializer=lambda m: json.loads(m.decode()),
                         auto_offset_reset='earliest')

for message in consumer:
    print(message.value)
```

## Project Structure

```
Kafka-/
├── readme.md
├── docker-compose.yml
├── producer/          # Producer code
├── consumer/          # Consumer code
└── scripts/           # Helper scripts
```

## Real-World Use Cases

1. **E-Commerce**: Orders → Payment processor, Inventory, Notifications
2. **Logs**: App logs → Elasticsearch → Dashboard
3. **Analytics**: User events → Aggregation → Analytics DB
4. **IoT**: Sensor data → Processing → Alerts

## Learning Plan

1. Set up Kafka with Docker
2. Create topics and test with console producer/consumer
3. Write Python producer and consumer
4. Implement consumer groups for parallel processing
5. Build end-to-end streaming pipeline

## Resources

- [Kafka Docs](https://kafka.apache.org/documentation/)
- [Confluent Tutorials](https://confluent.io/learn/kafka/)
