package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.deserializer.UserDeserializer;
import com.dch.tutorial.kafka.hbase.HBaseClientOperations;
import com.dch.tutorial.kafka.hbase.UserStore;
import com.dch.tutorial.kafka.model.User;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.LongDeserializer;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Consumer that consume user data and store into HBase.
 *
 * @author David.Christianto
 */
public class UserConsumer {

    static final String DEFAULT_GROUP = "UserConsumer";

    private final UserStore store;
    private final int giveUp;

    public UserConsumer(UserStore store, int giveUp) {
        this.store = store;
        this.giveUp = giveUp;
    }

    public static void main(String... args) {
        final Options options = Options.parseOrExit(args, "UserConsumer", DEFAULT_GROUP);
        try (UserStore store = new HBaseClientOperations()) {
            store.init();
            new UserConsumer(store, 100).runConsumer(createConsumer(options));
        } catch (IOException e) {
            System.err.println("Can't use HBase: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("Consumer stopped: " + e);
            System.exit(1);
        }
    }

    /**
     * Properties of the consumer. Auto commit is off: a close must not commit a batch that was not handled.
     */
    static Properties consumerProperties(Options options) {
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
    private static Consumer<Long, User> createConsumer(Options options) {
        final Properties props = consumerProperties(options);

        // Create the consumer using props.
        final Consumer<Long, User> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(options.topic()));
        return consumer;
    }

    /**
     * Consume until no record arrived for more than {@code giveUp} polls, storing each batch.
     * When storing a batch fails, nothing of that batch is committed and the failure is thrown,
     * so the batch is read again after a restart. The consumer is always closed.
     *
     * @param consumer Consumer, already subscribed or assigned.
     * @throws IOException If the store failed.
     */
    public void runConsumer(final Consumer<Long, User> consumer) throws IOException {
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
                    List<User> users = new ArrayList<>();
                    consumerRecords.forEach(record -> {
                        if (record.value() == null) {
                            return; // tombstone
                        }
                        System.out.printf("Consumer Record:(%d, %s, %d, %d)\n", record.key(), record.value().toString(),
                                record.partition(), record.offset());
                        users.add(record.value());
                    });
                    store.put(users);
                    store.scan().forEach(user -> System.out.println("-----" + user.toString()));
                    consumer.commitSync();
                }
            }
            consumer.commitSync();
            store.deleteTable();
            System.out.println("DONE");
        } finally {
            consumer.close();
        }
    }
}
