# 04 · Acknowledgments, Retries, and Idempotence

[All chapters](../README.md)

[Lab source](../starter/lab/)

```bash
cd starter/lab
chmod +x ./*.sh
export V2_CAPTURE_PORT=19297 COMPOSE_PROJECT_NAME=kafka-v2-deadline V2_REHEARSE=1
docker compose up -d --wait
bash ../prepare-client.sh
```

## 04A

```bash
./send-result.sh --case confirmed
```

## 04B

```bash
./send-result.sh --case rejected
```

## 04C

```bash
./send-result.sh --case deadline
```
