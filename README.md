# python-kafka-test

A simple Kafka load testing tool with a configurable producer and consumer. Designed for testing KEDA autoscaling behaviour: the producer builds lag, KEDA scales the consumer out, the consumer drains it.

## What it does

- **Producer** — sends messages to a topic at a configurable rate (one goroutine per replica).
- **Consumer** — reads messages with an optional artificial processing delay to simulate slow consumers and intentionally build lag.
- **KEDA ScaledObject** — scales the consumer deployment based on consumer group lag.

The typical test scenario:

1. Deploy the producer at a fast rate (e.g. 100 ms/msg).
2. Deploy the consumer with a slow processing delay (e.g. 500 ms/msg) so lag grows.
3. KEDA detects the lag and scales the consumer out until it catches up.

## Running locally

```bash
# install dependencies
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# set connection details
export KAFKA_BROKERS="localhost:9092"
export KAFKA_USERNAME="user"
export KAFKA_PASSWORD="secret"
export CONSUMER_GROUP="test-group"   # consumer only

# run producer (sends one message per second by default)
python main.py my-topic producer

# run consumer
python main.py my-topic consumer
```

Or use the helper script which sets up the venv automatically:

```bash
./run.sh my-topic producer
./run.sh my-topic consumer
```

### Environment variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `KAFKA_BROKERS` | yes | — | Comma-separated broker addresses |
| `KAFKA_USERNAME` | yes | — | SASL username |
| `KAFKA_PASSWORD` | yes | — | SASL password |
| `CONSUMER_GROUP` | consumer | — | Consumer group ID |
| `PRODUCE_INTERVAL_MS` | no | `1000` | Milliseconds between produced messages |
| `CONSUME_SLEEP_MS` | no | `0` | Artificial processing delay per message (ms) |

## Deploying via Helm

```bash
# install into its own namespace
./helm-install.sh

# override values inline
./helm-install.sh \
  --set kafka.brokers="broker1:9093,broker2:9093" \
  --set kafka.username="user" \
  --set kafka.password="secret" \
  --set producer.intervalMs=100 \
  --set consumer.processingDelayMs=500

# uninstall
./helm-uninstall.sh
```

## Key config knobs

### Produce rate

`producer.intervalMs` — milliseconds between messages per producer pod.

```
total msg/s = (1000 / intervalMs) * producer.replicas
```

Example: `intervalMs=100, replicas=2` → 20 msg/s.

### Consumer throughput

`consumer.processingDelayMs` — artificial sleep after each message per consumer pod.

```
max msg/s per pod = 1000 / processingDelayMs
```

To build lag intentionally, set this higher than `producer.intervalMs`.

### KEDA scaling

| Value | Default | Effect |
|---|---|---|
| `keda.enabled` | `true` | Toggle KEDA-managed scaling |
| `keda.minReplicas` | `0` | Scale to zero when idle |
| `keda.maxReplicas` | `10` | Upper bound on consumer pods |
| `keda.lagThreshold` | `50` | Messages of lag per replica before scaling out |
| `keda.pollingInterval` | `10` | Seconds between KEDA lag checks |
| `keda.cooldownPeriod` | `60` | Seconds before scaling back in after lag clears |
| `keda.scaleUpStabilizationWindowSeconds` | `30` | Absorbs rebalance-induced lag spikes; set ≥ rebalance duration |

Set `keda.enabled=false` and `consumer.replicas=N` for static scaling.

## Building the image

```bash
./push.sh            # builds and pushes dvdlevanon/python-kafka-test:latest
./push.sh v1.2.3     # also tags and pushes :v1.2.3
```
