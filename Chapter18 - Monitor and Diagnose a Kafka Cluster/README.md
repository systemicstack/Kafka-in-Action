# 18 · Monitor and Diagnose a Kafka Cluster

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
docker compose up -d broker annex
```

## 18-04

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 2 --replication-factor 1 --topic depot-scans
bash depot.sh seed
bash depot.sh read 2
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --describe --topic depot-scans
docker compose exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group depot-dispatch
```

## 18-07

```bash
bash depot.sh burst
docker compose exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group depot-dispatch
```

## 18-13

```bash
docker cp local/depot-timeouts.properties systemic-kafka-fresh-annex-1:/tmp/depot-timeouts.properties
addr=$(docker compose exec -T annex getent ahostsv4 broker | awk 'NR==1{print $1}')
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --describe --topic depot-scans
docker stop -t 8 systemic-kafka-fresh-broker-1
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${addr}:9092" --command-config /tmp/depot-timeouts.properties --describe --topic depot-scans
```

## 18-16

```bash
docker start systemic-kafka-fresh-broker-1
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --describe --topic depot-scans
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group depot-dispatch
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic depot-scans --group depot-dispatch --max-messages 3 --timeout-ms 14000 --consumer-property auto.commit.interval.ms=100 --formatter-property print.partition=true --formatter-property print.offset=true
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group depot-dispatch
```
