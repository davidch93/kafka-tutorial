package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.model.User;
import com.dch.tutorial.kafka.serializer.UserSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.LongSerializer;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.LongStream;

public class UserProducer {

    private final Options options;

    public UserProducer() {
        this(Options.defaults(null));
    }

    public UserProducer(Options options) {
        this.options = options;
    }

    public static void main(String... args) throws Exception {
        final Options options = Options.parseOrExit(args, "UserProducer", null);
        List<User> users = new ArrayList<>();
        long time = System.currentTimeMillis();
        LongStream.range(time, time + 5).forEach(index -> {
            User user = new User();
            user.setId(index);
            user.setFirstName("First " + index);
            user.setLastName("Last " + index);
            user.setEmail("Email " + index);
            users.add(user);
        });

        new UserProducer(options).runProducerSync(users);
    }

    /**
     * Properties of the producer.
     */
    Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "KafkaProducerExample");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, UserSerializer.class.getName());
        return props;
    }

    private Producer<Long, User> createProducer() {
        return new KafkaProducer<>(producerProperties());
    }

    /**
     * Method used to execute Kafka Producer, send synchronous message to
     * destination topic.
     *
     * @param users List of user to send.
     * @throws Exception If error occurred when send message.
     */
    public void runProducerSync(List<User> users) throws Exception {
        runProducerSync(createProducer(), users);
    }

    void runProducerSync(Producer<Long, User> producer, List<User> users) throws Exception {
        long time = System.currentTimeMillis();

        try {
            for (User user : users) {
                ProducerRecord<Long, User> record = new ProducerRecord<>(options.topic(), user.getId(), user);
                RecordMetadata metadata = producer.send(record).get();

                long elapsedTime = System.currentTimeMillis() - time;
                System.out.printf("sent record(key=%s value=%s) " + "meta(partition=%d, offset=%d) time=%d\n",
                        record.key(), record.value(), metadata.partition(), metadata.offset(), elapsedTime);
            }
        } finally {
            producer.flush();
            producer.close();
        }
    }
}
