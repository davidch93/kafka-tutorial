package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.model.User;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClientsTest {

    private static final TopicPartition TP = new TopicPartition("my-failsafe-topic", 0);

    /** Mock consumer that remembers the committed offset when it is closed, as it can't be asked afterwards. */
    static class Mock<V> extends MockConsumer<Long, V> {
        long committedAtClose = -1;

        Mock() {
            super("earliest");
        }

        @Override
        public void close() {
            var c = committed(java.util.Set.of(TP)).get(TP);
            committedAtClose = c == null ? -1 : c.offset();
            super.close();
        }
    }

    private static <V> Mock<V> consumerWith(List<ConsumerRecord<Long, V>> records) {
        Mock<V> consumer = new Mock<>();
        consumer.assign(List.of(TP));
        consumer.updateBeginningOffsets(Map.of(TP, 0L));
        for (ConsumerRecord<Long, V> r : records) {
            consumer.addRecord(r);
        }
        return consumer;
    }

    private static String capture(Runnable r) {
        PrintStream old = System.out;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        System.setOut(new PrintStream(out));
        try {
            r.run();
        } finally {
            System.setOut(old);
        }
        return out.toString();
    }

    @Test
    void stringConsumerSkipsTombstoneCommitsAndCloses() {
        Mock<String> consumer = consumerWith(List.of(
                new ConsumerRecord<>(TP.topic(), 0, 0L, 1L, "hello"),
                new ConsumerRecord<>(TP.topic(), 0, 1L, 2L, (String) null)));
        String out = capture(() -> new KafkaConsumerExample().runConsumer(consumer, 0));
        assertTrue(out.contains("Consumer Record:(1, hello, 0, 0)"));
        assertFalse(out.contains("Consumer Record:(2"));
        assertEquals(2L, consumer.committedAtClose);
        assertTrue(consumer.closed());
    }

    @Test
    void objectConsumerSkipsTombstone() {
        User user = new User();
        user.setId(1L);
        Mock<User> consumer = consumerWith(List.of(
                new ConsumerRecord<>(TP.topic(), 0, 0L, 1L, (User) null),
                new ConsumerRecord<>(TP.topic(), 0, 1L, 2L, user)));
        String out = capture(() -> new KafkaConsumerWithObjectExample().runConsumer(consumer, 0));
        assertTrue(out.contains("Consumer Record:(2, " + user + ", 0, 1)"));
        assertTrue(consumer.closed());
    }

    @Test
    void syncProducerSendsAndCloses() throws Exception {
        MockProducer<Long, String> producer = new MockProducer<>(true, null, new LongSerializer(),
                new StringSerializer());
        capture(() -> {
            try {
                new KafkaProducerExample().runProducerSync(producer, 3);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        assertEquals(3, producer.history().size());
        assertTrue(producer.closed());
    }

    @Test
    void asyncProducerReportsFailedSend() {
        MockProducer<Long, String> producer = new MockProducer<>(true, null, new LongSerializer(),
                new StringSerializer()) {
            @Override
            public synchronized java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> send(
                    org.apache.kafka.clients.producer.ProducerRecord<Long, String> record,
                    org.apache.kafka.clients.producer.Callback callback) {
                callback.onCompletion(null, new RuntimeException("broker down"));
                return null;
            }
        };
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new KafkaProducerExample().runProducerAsync(producer, 1));
        assertEquals("broker down", e.getCause().getMessage());
        assertTrue(producer.closed());
    }

    @Test
    void consumersDoNotAutoCommit() {
        // A closing consumer with auto commit would commit the positions of a batch that failed.
        assertFalse(autoCommit(new KafkaConsumerExample().consumerProperties()));
        assertFalse(autoCommit(new KafkaConsumerWithObjectExample().consumerProperties()));
    }

    private static boolean autoCommit(java.util.Properties props) {
        return new org.apache.kafka.clients.consumer.ConsumerConfig(props)
                .getBoolean(org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);
    }
}
