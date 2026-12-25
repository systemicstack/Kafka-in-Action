# 16 · Partition Sizing and Reassignment

[All chapters](../README.md)

[Lab source](../cluster/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
docker compose -f cluster/compose.json up -d
```

## 16-04

```bash
bash cluster/run.sh 16 baseline
```

## 16-07

```bash
bash cluster/run.sh 16 parallel
```

## 16-10

```bash
bash cluster/run.sh 16 keys
```

## 16-13

```bash
bash cluster/run.sh 16 broker-added
```

## 16-16

```bash
bash cluster/run.sh 16 candidate
```

## 16-19

```bash
bash cluster/run.sh 16 move
```

## 16-22

```bash
bash cluster/run.sh 16 skew
```

## 16-25

```bash
bash cluster/run.sh 16 reconcile
```
