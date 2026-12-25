# 17 · Kafka Security with TLS, SASL, and ACLs

[All chapters](../README.md)

[Lab source](../cluster/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
python cluster/security_fixture.py setup
```

## 17-04

```bash
bash cluster/run.sh 17 transport
```

## 17-07

```bash
bash cluster/run.sh 17 identity
```

## 17-10

```bash
bash cluster/run.sh 17 scoped-read
```

## 17-13

```bash
bash cluster/run.sh 17 permissions
```

## 17-16

```bash
bash cluster/run.sh 17 separate-writer
```

## 17-19

```bash
bash cluster/run.sh 17 layers
```

## 17-22

```bash
bash cluster/run.sh 17 rotation
```

## 17-25

```bash
bash cluster/run.sh 17 matrix
```
