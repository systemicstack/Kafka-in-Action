# 12 · Kafka Streams vs. ksqlDB

[All chapters](../README.md)

[Lab source](../Chapter12%20-%20Kafka%20Streams%20vs.%20ksqlDB/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml up -d
mvn -q -f workbench/streams/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
# Requires ksqlDB on http://127.0.0.1:18088 connected to kafka:29092 on kafka-series-workbench_default
```

## 12-05, 12-08, 12-14, 12-23

```bash
python 'Chapter12 - Kafka Streams vs. ksqlDB'/lab/compare_paths.py
```
