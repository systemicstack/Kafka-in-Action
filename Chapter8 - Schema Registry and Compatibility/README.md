# 08 · Schema Registry and Compatibility

[All chapters](../README.md)

[Lab source](../Chapter8%20-%20Schema%20Registry%20and%20Compatibility/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml --profile registry up -d
```

## 08-10, 08-13, 08-19

```bash
python 'Chapter8 - Schema Registry and Compatibility'/lab/evolution.py
```

## 08-16

```bash
python 'Chapter8 - Schema Registry and Compatibility'/lab/rollout_directions.py
```
