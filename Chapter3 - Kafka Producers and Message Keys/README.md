# 03 · Kafka Producers and Message Keys

[All chapters](../README.md)

[Lab source](../starter/lab/)

```bash
cd starter/lab
chmod +x ./*.sh
docker compose up -d --wait
bash ../prepare-client.sh
```

## 03A

```bash
./send-orders.sh --key-mode none
```

## 03B

```bash
./send-orders.sh --key-mode order-id
```

## 03C

```bash
./send-orders.sh --key-mode update-id
```
