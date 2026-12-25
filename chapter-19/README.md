# 19 · Isolating Workloads with Apache Kafka Clusters

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
docker compose up -d broker annex
```

## 19-07

```bash
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-cluster.sh cluster-id --bootstrap-server broker:9092
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-cluster.sh cluster-id --bootstrap-server annex:9092
```

## 19-10

```bash
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --topic museum-admissions --replication-factor 1 --partitions 1 --config retention.ms=3600000
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server annex:9092 --create --if-not-exists --topic museum-admissions --replication-factor 1 --partitions 1 --config retention.ms=900000
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker:9092 --entity-type topics --entity-name museum-admissions --describe
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server annex:9092 --entity-type topics --entity-name museum-admissions --describe
```

## 19-13

```bash
printf '%s\n' '{"ticket":"MU-120","environment":"station"}' | docker compose exec -T broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic museum-admissions
printf '%s\n' '{"ticket":"MU-450","environment":"annex"}' | docker compose exec -T annex /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server annex:9092 --topic museum-admissions
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic museum-admissions --from-beginning --timeout-ms 14000 --max-messages 1
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server annex:9092 --topic museum-admissions --from-beginning --timeout-ms 14000 --max-messages 1
```

## 19-16

```bash
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic museum-admissions --from-beginning --timeout-ms 14000 --max-messages 1 --group museum-scanner-pilot
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group museum-scanner-pilot
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server annex:9092 --describe --group museum-scanner-pilot
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server annex:9092 --topic museum-admissions --from-beginning --timeout-ms 14000 --max-messages 1 --group museum-scanner-pilot
docker exec systemic-kafka-fresh-annex-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server annex:9092 --describe --group museum-scanner-pilot
```
