package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.deserializer.UserDeserializer;
import com.dch.tutorial.kafka.model.User;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.LongDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaConsumerWithObjectExample {

    static final String DEFAULT_GROUP = "KafkaConsumerExample";

    private final Options options;

    public KafkaConsumerWithObjectExample() {
        this(Options.defaults(DEFAULT_GROUP));
    }

    public KafkaConsumerWithObjectExample(Options options) {
        this.options = options;
    }

    public static void main(String... args) throws Exception {
        new KafkaConsumerWithObjectExample(Options.parseOrExit(args, "KafkaConsumerWithObjectExample", DEFAULT_GROUP)).runConsumer();
    }

    /**
     * Properties of the consumer. Auto commit is off: a close must not commit a batch that was not handled.
     */
    Properties consumerProperties() {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, options.group());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, UserDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // offsets are committed by hand only
        return props;
    }

    /**
     * Method used to create Kafka Consumer.
     *
     * @return {@link KafkaConsumer}
     */
    private Consumer<Long, User> createConsumer() {
        final Properties props = consumerProperties();

        // Create the consumer using props.
        final Consumer<Long, User> consumer = new KafkaConsumer<>(props);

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
    void runConsumer(final Consumer<Long, User> consumer, final int giveUp) {
        try {
            int noRecordsCount = 0;
            boolean stopped = false;

            while (!stopped) {
                final ConsumerRecords<Long, User> consumerRecords = consumer.poll(Duration.ofSeconds(1));

                if (consumerRecords.isEmpty()) {
                    noRecordsCount++;
                    if (noRecordsCount > giveUp)
                        stopped = true;
                } else {
                    consumerRecords.forEach(record -> {
                        if (record.value() == null) {
                            return; // tombstone
                        }
                        System.out.printf("Consumer Record:(%d, %s, %d, %d)\n", record.key(), record.value().toString(),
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
