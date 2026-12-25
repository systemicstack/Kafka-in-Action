# 15 · Replication, Failover, and Durability

[All chapters](../README.md)

[Lab source](../cluster/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
docker compose -f cluster/compose.json up -d
```

## 15-04

```bash
bash cluster/run.sh 15 replicated
```

## 15-07, 15-10, 15-13, 15-19

```bash
bash cluster/run.sh 15 durability
```

## 15-25

```bash
bash cluster/run.sh 15 verified
```
