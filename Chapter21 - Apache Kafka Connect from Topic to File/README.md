# 21 · Apache Kafka Connect from Topic to File

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
docker compose up -d broker return-connect
```

## 21-07

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic library-returns
curl -sS --max-time 12 -w "\n"  http://127.0.0.1:18083/connector-plugins
curl -sS --max-time 12 -w "\n" -X POST -H 'Content-Type:application/json' --data-binary @local/library-sink.json http://127.0.0.1:18083/connectors
curl -sS --max-time 12 -w "\n"  http://127.0.0.1:18083/connectors/library-file/status
```

## 21-10

```bash
printf "%s\n" '{"return_id":"LB-9003","branch":"West"}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic library-returns
docker exec systemic-kafka-fresh-return-connect-1 cat /tmp/returned-books.jsonl
```

## 21-13

```bash
printf "%s\n" BROKEN-LB-9004 | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic library-returns
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic library-returns-invalid --from-beginning --timeout-ms 14000 --max-messages 1 --formatter-property print.headers=true
```

## 21-19

```bash
curl -sS --max-time 12 -w "\n" -X PUT http://127.0.0.1:18083/connectors/library-file/pause
curl -sS --max-time 12 -w "\n"  http://127.0.0.1:18083/connectors/library-file/status
printf "%s\n" '{"return_id":"LB-9010","branch":"North"}' | docker exec -i systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic library-returns
docker exec systemic-kafka-fresh-return-connect-1 cat /tmp/returned-books.jsonl
curl -sS --max-time 12 -w "\n" -X PUT http://127.0.0.1:18083/connectors/library-file/resume
curl -sS --max-time 12 -w "\n"  http://127.0.0.1:18083/connectors/library-file/status
docker exec systemic-kafka-fresh-return-connect-1 cat /tmp/returned-books.jsonl
```
