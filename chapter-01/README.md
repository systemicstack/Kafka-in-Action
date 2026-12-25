# 01 · What Is Kafka and When Would You Use It?

[All chapters](../README.md)

Use Docker Compose v2. Check that two independent consumers see the same order.

## Setup

```bash
cd starter/lab
```

## Start Kafka locally

```bash
docker version --format 'Client {{.Client.Version}} | Server {{.Server.Version}}'
docker compose version
docker compose up -d --wait
docker compose ps
```

## Publish once, read twice

```bash
./smoke-test.sh
```

## What to check

Inventory and Billing each read A104 at offset 0.

Stop this lab with `docker compose down` in the same shell. This retains the data volume.
