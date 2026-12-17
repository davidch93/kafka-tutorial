package com.dch.tutorial.kafka.deserializer;

import com.dch.tutorial.kafka.model.User;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;

/**
 * Deserializer class for converting bytes to {@link User}. A tombstone (null) gives null.
 *
 * @author David.Christianto
 */
public class UserDeserializer implements Deserializer<User> {

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
    }

    @Override
    public User deserialize(String topic, byte[] data) {
        if (data == null) {
            return null; // tombstone
        }
        try {
            return new ObjectMapper().readValue(data, User.class);
        } catch (IOException e) {
            throw new SerializationException("Can't deserialize a user from topic " + topic, e);
        }
    }

    @Override
    public void close() {
    }

}
