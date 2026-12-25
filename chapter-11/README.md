# 11 · Stateful Stream Processing and Time Windows

[All chapters](../README.md)

[Lab source](../chapter-11/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml up -d
mvn -q -f workbench/streams/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
```

## 11-13, 11-16, 11-22

```bash
python chapter-11/lab/windows_live.py
```

## 11-19

```bash
python chapter-11/lab/state_restore.py
```
