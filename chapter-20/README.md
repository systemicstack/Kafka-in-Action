# 20 · Kafka Listeners, SASL, and ACLs

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
docker compose up -d secure-meter
```

## 20-04

```bash
docker compose exec -T secure-meter /opt/kafka/bin/kafka-topics.sh --bootstrap-server secure-meter:9094 --command-config /lesson/admin.properties --create --if-not-exists --partitions 1 --replication-factor 1 --topic meter-readings
docker compose exec -T secure-meter /opt/kafka/bin/kafka-topics.sh --bootstrap-server secure-meter:9094 --command-config /lesson/admin.properties --create --if-not-exists --partitions 1 --replication-factor 1 --topic billing-events
printf '%s\n' '{"reading":"MT-881","volume_l":18}' | docker compose exec -T secure-meter /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server secure-meter:9094 --producer.config /lesson/admin.properties --topic meter-readings
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-cluster.sh cluster-id --bootstrap-server secure-meter:9097 --config /lesson/admin.properties
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-cluster.sh cluster-id --bootstrap-server secure-meter:9094 --config /lesson/admin.properties
```

## 20-10

```bash
docker exec systemic-kafka-fresh-secure-meter-1 grep -E "^security.protocol=|^sasl.mechanism=" /lesson/meter-reader.properties
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server secure-meter:9094 --command-config /lesson/meter-reader.properties | head -5
```

## 20-16

```bash
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server secure-meter:9094 --command-config /lesson/admin.properties --add --allow-principal User:meter_reader --consumer --topic meter-readings --group meter-audit
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server secure-meter:9094 --command-config /lesson/admin.properties --list --principal User:meter_reader
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server secure-meter:9094 --consumer.config /lesson/meter-reader.properties --topic meter-readings --group meter-audit --from-beginning --timeout-ms 10000 --max-messages 1
```

## 20-19

```bash
docker exec systemic-kafka-fresh-secure-meter-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server secure-meter:9094 --consumer.config /lesson/meter-reader.properties --topic billing-events --group meter-audit --from-beginning --timeout-ms 6500 --max-messages 1
```
