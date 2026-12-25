# 25 · Flink SQL Windows, Watermarks, and Late Events

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
mkdir -p vendor
jar=flink-sql-connector-kafka-5.1.0-2.2.jar
curl -fL "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/$jar" -o "vendor/$jar"
echo "f3db8802b23523d6dbc2142ac6c6a5fecdc99881b24d5e1db82256aa32568b6e  vendor/$jar" | shasum -a 256 -c - && docker compose --profile flink up -d broker jobmanager taskmanager
```

## 25-07

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic freezer-readings
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic freezer-summary
docker exec systemic-kafka-fresh-jobmanager-1 /opt/flink/bin/sql-client.sh -j /opt/flink/usrlib/flink-sql-connector-kafka-5.1.0-2.2.jar -f /lesson/freezer.sql
```

## 25-10

```bash
bash flink.sh window
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic freezer-readings --from-beginning --timeout-ms 14000 --max-messages 3
```

## 25-13

```bash
printf "%s\n" '{"reading_id":"FR-54","observed_at":"2026-01-07 09:05:40","zone":"F3"}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic freezer-readings
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic freezer-summary --from-beginning --timeout-ms 14000 --max-messages 1
```

## 25-16

```bash
printf "%s\n" '{"reading_id":"FR-55","observed_at":"2026-01-07 09:01:10","zone":"F3"}' '{"reading_id":"FR-56","observed_at":"2026-01-07 09:10:50","zone":"F3"}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic freezer-readings
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic freezer-summary --from-beginning --timeout-ms 14000 --max-messages 2
```
