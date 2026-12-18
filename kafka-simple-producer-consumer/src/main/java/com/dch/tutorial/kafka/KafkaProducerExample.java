package com.dch.tutorial.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Simple Kafka Producer client example.
 *
 * @author David.Christianto
 */
public class KafkaProducerExample {

    private final Options options;

    public KafkaProducerExample() {
        this(Options.defaults(null));
    }

    public KafkaProducerExample(Options options) {
        this.options = options;
    }

    public static void main(String... args) throws Exception {
        final Options options = Options.parseOrExit(args, "KafkaProducerExample", null);
        new KafkaProducerExample(options).runProducerSync(5);
        new KafkaProducerExample(options).runProducerAsync(5);
    }

    /**
     * Properties of the producer.
     */
    Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "KafkaProducerExample");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return props;
    }

    private Producer<Long, String> createProducer() {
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

    void runProducerSync(final Producer<Long, String> producer, final int sendMessageCount) throws Exception {
        long time = System.currentTimeMillis();

        try {
            for (long index = time; index < time + sendMessageCount; index++) {
                final ProducerRecord<Long, String> record = new ProducerRecord<>(options.topic(), index, "[Sync] Hello " + index);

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

    /**
     * Method used to execute Kafka Producer, send asynchronous message to
     * destination topic.
     * <p>
     * Kafka defines a Callback interface that you use for asynchronous operations.
     * The callback interface allows code to execute when the request is complete.
     * The async send method is used to send a record to a topic, and the provided
     * callback gets called when the send is acknowledged. The send method is
     * asynchronous, and when called returns immediately once the record gets stored
     * in the buffer of records waiting to post to the Kafka broker. The send method
     * allows sending many records in parallel without blocking to wait for the
     * response after each one.
     * </p>
     *
     * @param sendMessageCount Number of message to send.
     * @throws InterruptedException If error occurred when send message.
     */
    public void runProducerAsync(final int sendMessageCount) throws InterruptedException {
        runProducerAsync(createProducer(), sendMessageCount);
    }

    void runProducerAsync(final Producer<Long, String> producer, final int sendMessageCount)
            throws InterruptedException {
        long time = System.currentTimeMillis();
        final CountDownLatch countDownLatch = new CountDownLatch(sendMessageCount);
        final AtomicReference<Exception> failure = new AtomicReference<>();

        try {
            for (long index = time; index < time + sendMessageCount; index++) {
                final ProducerRecord<Long, String> record = new ProducerRecord<>(options.topic(), index,
                        "[Async] Hello " + index);

                producer.send(record, (metadata, exception) -> {
                    long elapsedTime = System.currentTimeMillis() - time;
                    if (metadata != null)
                        System.out.printf("sent record(key=%s value=%s) " + "meta(partition=%d, offset=%d) time=%d\n",
                                record.key(), record.value(), metadata.partition(), metadata.offset(), elapsedTime);
                    else
                        failure.compareAndSet(null, exception);

                    countDownLatch.countDown();
                });
            }
            if (!countDownLatch.await(25, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Not every record was acknowledged within 25 seconds");
            }
        } finally {
            producer.flush();
            producer.close();
        }
        if (failure.get() != null) {
            throw new IllegalStateException("Sending a record failed", failure.get());
        }
    }
}
