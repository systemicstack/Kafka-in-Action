# 13 · Testing and Troubleshooting Kafka Applications

[All chapters](../README.md)

[Lab source](../cluster/)

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r workbench/requirements.txt
docker compose -f cluster/compose.json up -d
mvn -q -f cluster/streams/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
```

## 13-04

```bash
bash cluster/run.sh 13 test
```

## 13-07

```bash
bash cluster/run.sh 13 live
```

## 13-10

```bash
bash cluster/run.sh 13 baseline
```

## 13-13

```bash
bash cluster/run.sh 13 slowdown
```

## 13-16

```bash
bash cluster/run.sh 13 skew
```

## 13-19

```bash
bash cluster/run.sh 13 repair
```

## 13-22

```bash
bash cluster/run.sh 13 retry
```

## 13-25

```bash
bash cluster/run.sh 13 regression
```
