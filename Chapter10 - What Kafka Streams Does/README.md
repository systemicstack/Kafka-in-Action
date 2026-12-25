# 10 · What Kafka Streams Does

[All chapters](../README.md)

[Lab source](../Chapter10%20-%20What%20Kafka%20Streams%20Does/lab/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
mkdir -p workbench/scratch workbench/connect-data
docker compose -f workbench/compose.yaml up -d
mvn -q -f workbench/streams/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
```

## 10-10, 10-16, 10-19, 10-25

```bash
python 'Chapter10 - What Kafka Streams Does'/lab/streams_live.py
```

## 10-22

```bash
python 'Chapter10 - What Kafka Streams Does'/lab/streams_live.py --independent-reader
```
