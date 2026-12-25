# 07 · Retention, Replay, and Log Compaction

[All chapters](../README.md)

[Lab source](../chapter-07/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml up -d
```

## 07-04, 07-07, 07-16, 07-19

```bash
python chapter-07/lab/replay.py
```

## 07-13, 07-22

```bash
python chapter-07/lab/compaction.py
```
