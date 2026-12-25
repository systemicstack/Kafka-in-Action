# 04 · Acknowledgments, Retries, and Idempotence

[All chapters](../README.md)

Use Docker Compose v2 and JDK 17. Use a separate shell. The deadline example temporarily pauses the disposable kafka-v2-deadline broker on port 19297. If interrupted, run `docker compose unpause kafka`.

## Setup

```bash
cd starter/lab
export V2_CAPTURE_PORT=19297 COMPOSE_PROJECT_NAME=kafka-v2-deadline V2_REHEARSE=1
docker compose up -d --wait
bash ../prepare-client.sh
```

## Read a confirmed write

```bash
./send-result.sh --case confirmed
```

## Read a broker rejection

```bash
./send-result.sh --case rejected
```

## Read a delivery timeout

```bash
./send-result.sh --case deadline
```

## What to check

Compare CONFIRMED, REJECTED and DEADLINE. A timeout alone leaves the outcome uncertain.

Stop this lab with `docker compose down` in the same shell. This retains the data volume.
