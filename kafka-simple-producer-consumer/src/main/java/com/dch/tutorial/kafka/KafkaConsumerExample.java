package com.dch.tutorial.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Simple Kafka Consumer client example.
 *
 * @author David.Christianto
 */
public class KafkaConsumerExample {

    static final String DEFAULT_GROUP = "KafkaConsumerExample";

    private final Options options;

    public KafkaConsumerExample() {
        this(Options.defaults(DEFAULT_GROUP));
    }

    public KafkaConsumerExample(Options options) {
        this.options = options;
    }

    public static void main(String... args) throws Exception {
        new KafkaConsumerExample(Options.parseOrExit(args, "KafkaConsumerExample", DEFAULT_GROUP)).runConsumer();
    }

    /**
     * Properties of the consumer. Auto commit is off: a close must not commit a batch that was not handled.
     */
    Properties consumerProperties() {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, options.group());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // offsets are committed by hand only
        return props;
    }

    /**
     * Method used to create Kafka Consumer.
     *
     * @return {@link KafkaConsumer}
     */
    private Consumer<Long, String> createConsumer() {
        final Properties props = consumerProperties();

        // Create the consumer using props.
        final Consumer<Long, String> consumer = new KafkaConsumer<>(props);

        // Subscribe to the topic.
        consumer.subscribe(Collections.singletonList(options.topic()));
        return consumer;
    }

    /**
     * Method used to run Kafka Consumer.
     */
    public void runConsumer() {
        runConsumer(createConsumer(), 100);
    }

    /**
     * Consume until no record arrived for more than {@code giveUp} polls. Tombstones are skipped.
     * The consumer is always closed.
     *
     * @param consumer Consumer, already subscribed or assigned.
     * @param giveUp   Number of empty polls to tolerate before stopping.
     */
    void runConsumer(final Consumer<Long, String> consumer, final int giveUp) {
        try {
            int noRecordsCount = 0;
            boolean stopped = false;

            while (!stopped) {
                final ConsumerRecords<Long, String> consumerRecords = consumer.poll(Duration.ofSeconds(1));

                if (consumerRecords.isEmpty()) {
                    noRecordsCount++;
                    if (noRecordsCount > giveUp)
                        stopped = true;
                } else {
                    consumerRecords.forEach(record -> {
                        if (record.value() == null) {
                            return; // tombstone
                        }
                        System.out.printf("Consumer Record:(%d, %s, %d, %d)\n", record.key(), record.value(),
                                record.partition(), record.offset());
                    });
                }
                consumer.commitSync();
            }
            System.out.println("DONE");
        } finally {
            consumer.close();
        }
    }
}
