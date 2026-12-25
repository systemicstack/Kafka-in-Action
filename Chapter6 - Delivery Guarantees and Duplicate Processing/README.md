# 06 · Delivery Guarantees and Duplicate Processing

[All chapters](../README.md)

[Lab source](../Chapter6%20-%20Delivery%20Guarantees%20and%20Duplicate%20Processing/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml up -d
```

## 06-04, 06-07, 06-10, 06-13, 06-16, 06-19, 06-22

```bash
python 'Chapter6 - Delivery Guarantees and Duplicate Processing'/lab/delivery.py --database workbench/scratch/orders-$(date +%s).db
```
