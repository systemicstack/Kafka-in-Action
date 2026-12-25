# 22 · Schema Evolution and Data Contracts in Kafka

[All chapters](../README.md)

[Lab source](../integration/)

```bash
cd integration
export COMPOSE_FILE=compose.yaml:compose.production.yaml
python3 -m venv .venv
source .venv/bin/activate
python -m pip install avro
docker compose up -d broker
```

## 22-07

```bash
docker compose exec -T broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --partitions 1 --replication-factor 1 --topic warehouse-contracts
python3 local/avro_contract.py write | docker compose exec -T broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:9092 --topic warehouse-contracts
cat local/warehouse_v1.avsc
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic warehouse-contracts --from-beginning --timeout-ms 14000 --max-messages 1  2>/dev/null | python3 local/avro_contract.py v1
```

## 22-13

```bash
cat local/warehouse_v2.avsc
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic warehouse-contracts --from-beginning --timeout-ms 14000 --max-messages 1  2>/dev/null | python3 local/avro_contract.py v2
```

## 22-16

```bash
cat local/warehouse_incompatible.avsc
docker exec systemic-kafka-fresh-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:9092 --topic warehouse-contracts --from-beginning --timeout-ms 14000 --max-messages 1  2>/dev/null | python3 local/avro_contract.py incompatible
```
