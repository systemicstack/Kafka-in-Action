# 14 · Kafka Brokers, Controllers, and KRaft

[All chapters](../README.md)

[Lab source](../cluster/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
docker compose -f cluster/compose.json up -d
```

## 14-04

```bash
bash cluster/run.sh 14 metadata
```

## 14-07

```bash
bash cluster/run.sh 14 leaders
```

## 14-10

```bash
bash cluster/run.sh 14 placement
```

## 14-13

```bash
bash cluster/run.sh 14 map
```

## 14-16

```bash
bash cluster/run.sh 14 quorum
```

## 14-19

```bash
bash cluster/run.sh 14 majority
```

## 14-22

```bash
bash cluster/run.sh 14 signatures
```

## 14-25

```bash
bash cluster/run.sh 14 diagnosis
```
