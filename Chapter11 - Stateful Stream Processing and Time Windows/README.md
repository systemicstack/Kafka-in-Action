# 11 · Stateful Stream Processing and Time Windows

[All chapters](../README.md)

[Lab source](../Chapter11%20-%20Stateful%20Stream%20Processing%20and%20Time%20Windows/lab/)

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
python 'Chapter11 - Stateful Stream Processing and Time Windows'/lab/windows_live.py
```

## 11-19

```bash
python 'Chapter11 - Stateful Stream Processing and Time Windows'/lab/state_restore.py
```
