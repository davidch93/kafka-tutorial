package com.dch.tutorial.kafka.hbase;

import com.dch.tutorial.kafka.model.User;

import java.io.IOException;
import java.util.List;

/**
 * Where the consumer keeps its users. Behind an interface so a test can replace HBase.
 *
 * @author David.Christianto
 */
public interface UserStore extends AutoCloseable {

    /**
     * Create the table when it is missing.
     */
    void init() throws IOException;

    /**
     * Store every user, or throw.
     */
    void put(List<User> users) throws IOException;

    /**
     * All stored users.
     */
    List<User> scan() throws IOException;

    /**
     * Delete the table.
     */
    void deleteTable() throws IOException;

    @Override
    void close() throws IOException;
}
