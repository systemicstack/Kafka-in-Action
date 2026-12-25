# 02 · Topics, Partitions, and Offsets

[All chapters](../README.md)

[Lab source](../starter/lab/)

```bash
cd starter/lab
chmod +x ./*.sh
docker compose up -d --wait
bash ../prepare-client.sh
./run-fixture.sh seed orders
```

## 02A

```bash
./orders-topic.sh
./read-order.sh --partition 0 --offset 0 --count 2
./read-order.sh --partition 1 --offset 0 --count 2
```

## 02B

```bash
./read-order.sh --partition 0 --offset 1 --count 1
./read-order.sh --partition 1 --offset 1 --count 1
./read-order.sh --partition 0 --offset 0 --count 1
./read-order.sh --partition 1 --offset 0 --count 1
```
