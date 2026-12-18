package com.dch.tutorial.kafka;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OptionsTest {

    @Test
    void defaultsAreTodaysValues() {
        Options o = Options.parse(new String[0], "G");
        assertEquals("localhost:9092,localhost:9093,localhost:9094", o.bootstrapServers());
        assertEquals("my-failsafe-topic", o.topic());
        assertEquals("G", o.group());
    }

    @Test
    void optionsOverrideDefaults() {
        Options o = Options.parse(new String[]{"--topic", "t", "--group", "g", "--bootstrap-servers", "h:1"}, "G");
        assertEquals("h:1", o.bootstrapServers());
        assertEquals("t", o.topic());
        assertEquals("g", o.group());
    }

    @Test
    void unknownOptionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> Options.parse(new String[]{"--nope", "x"}, "G"));
        assertThrows(IllegalArgumentException.class, () -> Options.parse(new String[]{"stray"}, "G"));
    }

    @Test
    void optionWithoutValueIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> Options.parse(new String[]{"--topic"}, "G"));
        assertThrows(IllegalArgumentException.class,
                () -> Options.parse(new String[]{"--topic", "--group", "g"}, "G"));
    }

    @Test
    void producerHasNoGroup() {
        assertThrows(IllegalArgumentException.class, () -> Options.parse(new String[]{"--group", "g"}, null));
        assertNull(Options.parse(new String[0], null).group());
    }

    @Test
    void usageNamesTheOptions() {
        assertTrue(Options.usage("X", true).contains("--group"));
        assertFalse(Options.usage("X", false).contains("--group"));
    }

    @Test
    void consumersUseTheOptions() {
        Options o = new Options("h:1", "t", "g");
        for (java.util.Properties p : java.util.List.of(new KafkaConsumerExample(o).consumerProperties(),
                new KafkaConsumerWithObjectExample(o).consumerProperties())) {
            assertEquals("h:1", p.get("bootstrap.servers"));
            assertEquals("g", p.get("group.id"));
        }
    }

    @Test
    void defaultGroupsAreKept() {
        assertEquals("KafkaConsumerExample", new KafkaConsumerExample().consumerProperties().get("group.id"));
        assertEquals("KafkaConsumerExample",
                new KafkaConsumerWithObjectExample().consumerProperties().get("group.id"));
    }
}
