# Systemic Stack · Kafka labs

Start each chapter from the repository root in Bash. Use a disposable local Docker environment. The examples create topics and write synthetic events.

| Chapter | Lab |
| --- | --- |
| 01 | [What Is Kafka and When Would You Use It?](chapter-01/) |
| 02 | [Topics, Partitions, and Offsets](chapter-02/) |
| 03 | [Kafka Producers and Message Keys](chapter-03/) |
| 04 | [Acknowledgments, Retries, and Idempotence](chapter-04/) |

## Running the examples

Install Docker with Compose v2. Chapters 2–4 also need JDK 17 with both `java` and `javac` on your PATH. Open a new Bash shell at the repository root for each chapter and run its blocks in order.

The [shared lab](starter/lab/) contains the broker configuration and shell commands. [Fixture.java](starter/lab/Fixture.java) creates sample orders and runs the producer examples. The [build script](starter/prepare-client.sh) copies the matching Kafka libraries from the local container and compiles the example.

Keep ports 19296 and 19297 available. If a topic already exists, use the existing records for chapter 2 or start with a fresh disposable project for chapter 3 by running `export COMPOSE_PROJECT_NAME=orders-$(date +%s)` before setup. Chapter 4 uses a dedicated broker to demonstrate a timeout.
