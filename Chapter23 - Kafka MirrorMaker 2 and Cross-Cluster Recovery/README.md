# 23 · Kafka MirrorMaker 2 and Cross-Cluster Recovery

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
docker compose up -d broker annex
```

## 23-04

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic rail-schedules
docker compose up -d rail-mirror
grep -E "^clusters=|^station->annex.(enabled|topics)=|^annex->station.enabled=" local/mirror.properties
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server annex:9092 --describe --topic station.rail-schedules
```

## 23-07

```bash
printf "%s\n" '{"schedule":"RS-208","platform":4}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic rail-schedules
printf "%s\n" '{"schedule":"RS-212","platform":7}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic rail-schedules
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server annex:9092 --topic station.rail-schedules --from-beginning --timeout-ms 14000 --max-messages 2
```

## 23-10

```bash
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-cluster.sh cluster-id --bootstrap-server annex:9092
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server annex:9092 --topic station.rail-schedules --from-beginning --timeout-ms 14000 --max-messages 2
```
