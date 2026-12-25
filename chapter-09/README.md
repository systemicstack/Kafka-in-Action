# 09 · Kafka Connect for Data Integration

[All chapters](../README.md)

[Lab source](../chapter-09/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml --profile connect up -d
```

## 09-05, 09-10, 09-19

```bash
python chapter-09/lab/connect_roundtrip.py
```

## 09-22

```bash
python chapter-09/lab/connect_restart.py
# Release the local Connect port before chapter 21
docker compose -f workbench/compose.yaml --profile connect stop connect
```
