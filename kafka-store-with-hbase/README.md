# Kafka Consumer Store With HBase
Kafka consumer store With HBase tutorial.

# Before You Start
1. [Requirements](https://github.com/davidch93/kafka-tutorial/blob/master/kafka-simple-producer-consumer/README.md#before-you-start)
2. Start Server HBase
   ```bash
   $ hbase/bin/start-hbase.sh
   ```

# Run the Examples
Run these from the root of the repository, after the topic exists and HBase runs. Both take
`--bootstrap-servers` (default `localhost:9092,localhost:9093,localhost:9094`) and `--topic`
(default `my-failsafe-topic`), the consumer also `--group` (default `UserConsumer`).
An unknown option, or one without its value, prints the usage and exits with 2.
Start the consumer first: the first time a group joins it reads only the records produced after that, and later it resumes from its committed offsets.

1. Consumer, which stores the users into HBase
   ```bash
   $ mvn -q -pl kafka-store-with-hbase compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.UserConsumer
   ```
2. Producer, in another terminal
   ```bash
   $ mvn -q -pl kafka-store-with-hbase compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.UserProducer
   ```
3. With other values, for example on one broker:
   ```bash
   $ mvn -q -pl kafka-store-with-hbase compile exec:java \
         -Dexec.mainClass=com.dch.tutorial.kafka.UserProducer \
         -Dexec.args="--bootstrap-servers localhost:9092 --topic my-failsafe-topic"
   ```
