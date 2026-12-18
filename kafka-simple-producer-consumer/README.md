# Simple Producer Consumer
Kafka simple Producer & Consumer tutorial.

## Basic Knowledge
1. [Kafka Failover Cluster](http://cloudurable.com/blog/kafka-tutorial-kafka-failover-kafka-cluster/index.html)

## Before You Start
The examples need Kafka 4 (KRaft mode, no ZooKeeper), Docker, Java 21 and Maven. Start a cluster in one of
the two ways below, both with the official `apache/kafka` image. The examples use the topic `my-failsafe-topic`.

### A. One broker
1. Start the broker
   ```bash
   $ docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
   ```
2. Create the topic
   ```bash
   $ docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
         --create --topic my-failsafe-topic --partitions 13 --replication-factor 1
   ```
3. List the topics
   ```bash
   $ docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   ```
4. Run every example with `--bootstrap-servers localhost:9092`, as the defaults name three brokers.
5. Stop it with `docker rm -f kafka`.

### B. Three brokers
These are the brokers the defaults name: `localhost:9092`, `localhost:9093` and `localhost:9094`.
1. Start the brokers, each one both broker and controller
   ```bash
   $ docker network create kafka-net
   $ for i in 1 2 3; do
       port=$((9090 + i))
       docker run -d --name kafka-$i --network kafka-net -p $port:$port \
         -e CLUSTER_ID=5L6g3nShT-eMCtK--X86sw \
         -e KAFKA_NODE_ID=$i \
         -e KAFKA_PROCESS_ROLES=broker,controller \
         -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:29093,2@kafka-2:29093,3@kafka-3:29093 \
         -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
         -e KAFKA_LISTENERS=HOST://:$port,INTERNAL://:19092,CONTROLLER://:29093 \
         -e KAFKA_ADVERTISED_LISTENERS=HOST://localhost:$port,INTERNAL://kafka-$i:19092 \
         -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT \
         -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
         -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
         -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
         -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
         apache/kafka:4.4.0
     done
   ```
2. Wait a few seconds, then create the topic
   ```bash
   $ docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
         --create --topic my-failsafe-topic --partitions 13 --replication-factor 3
   ```
   If it says that fewer than 3 brokers are registered, the brokers are still starting: run it again.
3. List the topics
   ```bash
   $ docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --list
   ```
4. Run the examples without the `--bootstrap-servers` option.
5. Stop them with `docker rm -f kafka-1 kafka-2 kafka-3 && docker network rm kafka-net`.

## Run the Examples
Run these from the root of the repository. Each example takes these options, and the values below are the defaults:

| Option                | Default                                     | Examples        |
|-----------------------|---------------------------------------------|-----------------|
| `--bootstrap-servers` | `localhost:9092,localhost:9093,localhost:9094` | all             |
| `--topic`             | `my-failsafe-topic`                         | all             |
| `--group`             | `KafkaConsumerExample`                      | consumers only  |

An unknown option, or one without its value, prints the usage and exits with 2.
Both consumers default to the same group, so run one at a time or give one of them its own `--group`.

A consumer reads only the records produced after it joined its group the first time, so **start the consumer
first**, in one terminal, and the producer in another. A consumer stops by itself after about 100 seconds without records.

1. Consumer, which prints each record
   ```bash
   $ mvn -q -pl kafka-simple-producer-consumer compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.KafkaConsumerExample
   ```
2. Producer, which sends 5 records synchronously and 5 asynchronously
   ```bash
   $ mvn -q -pl kafka-simple-producer-consumer compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.KafkaProducerExample
   ```
   The consumer prints the 10 records.
3. With a `User` object as value: `KafkaProducerWithObjectExample` and `KafkaConsumerWithObjectExample`.
4. With other values, for example on one broker:
   ```bash
   $ mvn -q -pl kafka-simple-producer-consumer compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.KafkaConsumerExample \
         -Dexec.args="--bootstrap-servers localhost:9092 --topic my-failsafe-topic --group my-group"
   ```
