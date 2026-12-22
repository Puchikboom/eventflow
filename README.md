# EventFlow — transactional outbox lab

Original event-driven architecture reference implementing a versioned order event, local SQLite transaction and RabbitMQ broker confirmation. A projection consumer uses an inbox table to deduplicate deliveries.

```mermaid
flowchart LR
 A[Order command] --> B[One SQLite transaction]
 B --> C[(Orders)]
 B --> D[(Outbox)]
 D --> E[Relay and publisher confirmation]
 E --> F[RabbitMQ durable queue]
 F --> G[Consumer]
 G --> H[One projection transaction]
 H --> I[(Inbox IDs)]
 H --> J[(Inventory projection)]
 H --> K[Broker acknowledgement]
```

## Run

Python 3.10+, optional RabbitMQ 3.13 in a dedicated local development instance.

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
python eventflow.py order "Synthetic keyboard" 2
# Set EVENTFLOW_AMQP_URL to your disposable local broker connection URI.
python eventflow.py relay
python eventflow.py consume
python eventflow.py projection
```

The order and outbox event are inserted atomically. The relay marks publication only after confirmation; failure leaves the record pending. Publication is at-least-once under retries, not exactly-once delivery. The consumer commits deduplication and projection update together, then acknowledges the broker delivery. Replaying the same event ID has no additional projection effect.

CI starts an isolated RabbitMQ instance and checks actual publisher confirmation and duplicate delivery. Local unit tests simulate failure, transaction rollback and replay without a broker.

## Scope

A single-host educational vertical slice, not a deployed distributed platform. The write database and projection share one SQLite file by default, for easy experimentation. A production design would need independently deployed service stores, relay leasing for concurrency, dead-letter routing, backoff, monitoring, schema evolution, consumer authorization and retention policies. Invalid deliveries are discarded in the demo. Use only a dedicated development queue/broker; never send actual business data. No public server or external services configured.
