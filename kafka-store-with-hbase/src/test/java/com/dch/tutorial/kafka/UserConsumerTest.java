package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.deserializer.UserDeserializer;
import com.dch.tutorial.kafka.hbase.UserStore;
import com.dch.tutorial.kafka.model.User;
import com.dch.tutorial.kafka.serializer.UserSerializer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class UserConsumerTest {

    private static final TopicPartition TP = new TopicPartition("my-failsafe-topic", 0);

    static class FakeStore implements UserStore {
        final List<User> stored = new ArrayList<>();
        boolean failPut;
        boolean deleted;

        public void init() {
        }

        public void put(List<User> users) throws IOException {
            if (failPut) {
                throw new IOException("write failed");
            }
            stored.addAll(users);
        }

        public List<User> scan() {
            return stored;
        }

        public void deleteTable() {
            deleted = true;
        }

        public void close() {
        }
    }

    private static User user(long id) {
        User u = new User();
        u.setId(id);
        u.setFirstName("f" + id);
        return u;
    }

    /** Mock consumer that remembers the committed offset when it is closed, as it can't be asked afterwards. */
    static class Mock extends MockConsumer<Long, User> {
        long committedAtClose = -1;

        Mock() {
            super("earliest");
        }

        @Override
        public void close() {
            var c = committed(Set.of(TP)).get(TP);
            committedAtClose = c == null ? -1 : c.offset();
            super.close();
        }
    }

    private static Mock consumer(User... values) {
        Mock consumer = new Mock();
        consumer.assign(List.of(TP));
        consumer.updateBeginningOffsets(Map.of(TP, 0L));
        long offset = 0;
        for (User v : values) {
            consumer.addRecord(new ConsumerRecord<>(TP.topic(), 0, offset, offset, v));
            offset++;
        }
        return consumer;
    }

    @Test
    void storesUsersSkipsTombstonesAndCommits() throws Exception {
        FakeStore store = new FakeStore();
        Mock consumer = consumer(user(1), null, user(3));
        new UserConsumer(store, 0).runConsumer(consumer);
        assertEquals(2, store.stored.size());
        assertTrue(store.deleted);
        assertEquals(3L, consumer.committedAtClose);
        assertTrue(consumer.closed());
    }

    @Test
    void failedWriteCommitsNothing() {
        FakeStore store = new FakeStore();
        store.failPut = true;
        Mock consumer = consumer(user(1), user(2));
        assertThrows(IOException.class, () -> new UserConsumer(store, 0).runConsumer(consumer));
        assertEquals(-1L, consumer.committedAtClose);
        assertFalse(store.deleted);
        assertTrue(consumer.closed());
    }

    @Test
    void serializersRoundTripAndHandleBadInput() {
        byte[] bytes = new UserSerializer().serialize("t", user(7));
        assertEquals(7L, new UserDeserializer().deserialize("t", bytes).getId());
        assertNull(new UserDeserializer().deserialize("t", null));
        assertThrows(org.apache.kafka.common.errors.SerializationException.class,
                () -> new UserDeserializer().deserialize("t", "nope".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void consumerDoesNotAutoCommit() {
        // A closing consumer with auto commit would commit the positions of a batch that failed.
        assertFalse(new org.apache.kafka.clients.consumer.ConsumerConfig(UserConsumer.consumerProperties(Options.defaults(UserConsumer.DEFAULT_GROUP)))
                .getBoolean(org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }
}
