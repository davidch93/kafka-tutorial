package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.model.User;
import com.dch.tutorial.kafka.serializer.UserSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.LongSerializer;

import java.util.Properties;

public class KafkaProducerWithObjectExample {

    private final Options options;

    public KafkaProducerWithObjectExample() {
        this(Options.defaults(null));
    }

    public KafkaProducerWithObjectExample(Options options) {
        this.options = options;
    }

    public static void main(String... args) throws Exception {
        new KafkaProducerWithObjectExample(Options.parseOrExit(args, "KafkaProducerWithObjectExample", null))
                .runProducerSync(5);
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
     * @param sendMessageCount Number of message to send.
     * @throws Exception If error occurred when send message.
     */
    public void runProducerSync(final int sendMessageCount) throws Exception {
        runProducerSync(createProducer(), sendMessageCount);
    }

    void runProducerSync(final Producer<Long, User> producer, final int sendMessageCount) throws Exception {
        long time = System.currentTimeMillis();

        try {
            for (long index = time; index < time + sendMessageCount; index++) {
                User user = new User();
                user.setId(index);
                user.setName("[Sync] Hello " + index);

                final ProducerRecord<Long, User> record = new ProducerRecord<>(options.topic(), index, user);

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
