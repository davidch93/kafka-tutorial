package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.hbase.HBaseClientOperations;
import com.dch.tutorial.kafka.model.User;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Runs the store against a real HBase on localhost. Skipped unless started with {@code -Dhbase.live=true}, so
 * {@code ./check} does not need one:
 * {@code mvn test -pl kafka-store-with-hbase -Dhbase.live=true -Dtest=HBaseLiveTest}.
 * <p>
 * The store has a fixed table name, so this test creates and drops the "user" table. It does nothing when that
 * table already exists, so it can't destroy data. Use a throwaway HBase.
 */
@EnabledIfSystemProperty(named = "hbase.live", matches = "true")
class HBaseLiveTest {

    @Test
    void createsTableWritesAndReadsUsers() throws Exception {
        try (HBaseClientOperations store = new HBaseClientOperations()) {
            assumeFalse(store.isTableExists(), "table 'user' already exists; not touching it");
            try {
                store.init();
                assertTrue(store.isTableExists());

                User user = new User();
                user.setId(7L);
                user.setFirstName("first");
                user.setLastName("last");
                user.setEmail("a@b.c");
                store.put(List.of(user));

                List<User> users = store.scan();
                assertEquals(1, users.size());
                assertEquals(7L, users.get(0).getId());
                assertEquals("a@b.c", users.get(0).getEmail());
            } finally {
                store.deleteTable();
            }
        }
    }
}
