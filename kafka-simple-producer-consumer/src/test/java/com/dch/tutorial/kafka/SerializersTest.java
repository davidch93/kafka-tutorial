package com.dch.tutorial.kafka;

import com.dch.tutorial.kafka.deserializer.UserDeserializer;
import com.dch.tutorial.kafka.model.User;
import com.dch.tutorial.kafka.serializer.UserSerializer;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class SerializersTest {

    @Test
    void roundTrip() {
        User user = new User();
        user.setId(1L);
        user.setName("a");
        byte[] bytes = new UserSerializer().serialize("t", user);
        User back = new UserDeserializer().deserialize("t", bytes);
        assertEquals(1L, back.getId());
        assertEquals("a", back.getName());
    }

    @Test
    void tombstoneStaysNull() {
        assertNull(new UserDeserializer().deserialize("t", null));
        assertNull(new UserSerializer().serialize("t", null));
    }

    @Test
    void unreadableValueThrows() {
        byte[] bytes = "not json".getBytes(StandardCharsets.UTF_8);
        SerializationException e = assertThrows(SerializationException.class,
                () -> new UserDeserializer().deserialize("t", bytes));
        assertNotNull(e.getCause());
    }

    @Test
    void unwritableValueThrows() {
        User user = new User() {
            @Override
            public Long getId() {
                throw new IllegalStateException("boom");
            }
        };
        // Jackson wraps getter failures in a JsonMappingException (an IOException).
        assertThrows(SerializationException.class, () -> new UserSerializer().serialize("t", user));
    }
}
