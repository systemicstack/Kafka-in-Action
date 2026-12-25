# 02 · Topics, Partitions, and Offsets

[All chapters](../README.md)

Use Docker Compose v2 and JDK 17. Seed once per fresh volume. On repeat runs skip the seed command.

## Setup

```bash
cd starter/lab
docker compose up -d --wait
bash ../prepare-client.sh
./run-fixture.sh seed orders
```

## Inspect the topic and read both logs

```bash
./orders-topic.sh
./read-order.sh --partition 0 --offset 0 --count 2
./read-order.sh --partition 1 --offset 0 --count 2
```

## Read four complete addresses

```bash
./read-order.sh --partition 0 --offset 1 --count 1
./read-order.sh --partition 1 --offset 1 --count 1
./read-order.sh --partition 0 --offset 0 --count 1
./read-order.sh --partition 1 --offset 0 --count 1
```

## What to check

Compare offset 1 across both partitions. A lookup needs the topic, partition and offset.

Stop this lab with `docker compose down` in the same shell. This retains the data volume.
