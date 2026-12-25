# 03 · Kafka Producers and Message Keys

[All chapters](../README.md)

Use Docker Compose v2 and JDK 17. Each mode creates its own topic. Run each once per fresh volume.

## Setup

```bash
cd starter/lab
docker compose up -d --wait
bash ../prepare-client.sh
```

## Send the updates with no key

```bash
./send-orders.sh --key-mode none
```

## Use the order ID as the key

```bash
./send-orders.sh --key-mode order-id
```

## Use the update ID as the key

```bash
./send-orders.sh --key-mode update-id
```

## What to check

Compare the partition for repeated updates to one order. Using the order ID keeps those updates together while the partition count stays fixed.

Stop this lab with `docker compose down` in the same shell. This retains the data volume.
