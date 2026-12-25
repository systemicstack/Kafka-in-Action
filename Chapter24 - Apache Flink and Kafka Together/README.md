# 24 · Apache Flink and Kafka Together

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

## 24-07

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic dock-events
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic dock-alerts
docker exec systemic-kafka-fresh-jobmanager-1 /opt/flink/bin/sql-client.sh -j /opt/flink/usrlib/flink-sql-connector-kafka-5.1.0-2.2.jar -f /lesson/dock-tables.sql
```

## 24-10

```bash
bash flink.sh scans
docker exec systemic-kafka-fresh-jobmanager-1 /opt/flink/bin/sql-client.sh -j /opt/flink/usrlib/flink-sql-connector-kafka-5.1.0-2.2.jar -f /lesson/dock-rule.sql
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic dock-alerts --from-beginning --timeout-ms 14000 --max-messages 2
```

## 24-13

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic dock-events --from-beginning --max-messages 4
docker compose exec -T broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic dock-alerts --from-beginning --max-messages 2
```
