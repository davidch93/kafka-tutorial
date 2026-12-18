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
    void usageShowsTheDefaultGroup() {
        assertTrue(Options.usage("X", "G").contains("--group G"));
        assertFalse(Options.usage("X", null).contains("--group"));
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

    /** Run {@code main} of a class in its own JVM, as a user would, with its output merged. */
    private static Object[] runMain(String mainClass, String... args) throws Exception {
        java.util.List<String> cmd = new java.util.ArrayList<>(java.util.List.of(
                java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), "com.dch.tutorial.kafka." + mainClass));
        cmd.addAll(java.util.List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes());
        return new Object[]{p.waitFor(), out};
    }

    private static void assertRejected(String mainClass, boolean consumer, String... args) throws Exception {
        Object[] r = runMain(mainClass, args);
        String out = (String) r[1];
        assertEquals(2, r[0], out);
        assertTrue(out.contains("Usage: " + mainClass), out);
        assertEquals(consumer, out.contains("--group <group>"), out);
        assertFalse(out.contains("values:"), "a client was created: " + out);
        assertFalse(out.contains("HBase"), out);
    }

    @Test
    void kafkaProducerExampleRejectsBadArguments() throws Exception {
        assertRejected("KafkaProducerExample", false, "--nope");
        assertRejected("KafkaProducerExample", false, "--topic");
        assertRejected("KafkaProducerExample", false, "--topic", "t", "stray");
        assertRejected("KafkaProducerExample", false, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void kafkaProducerWithObjectExampleRejectsBadArguments() throws Exception {
        assertRejected("KafkaProducerWithObjectExample", false, "--nope");
        assertRejected("KafkaProducerWithObjectExample", false, "--topic");
        assertRejected("KafkaProducerWithObjectExample", false, "--topic", "t", "stray");
        assertRejected("KafkaProducerWithObjectExample", false, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void kafkaConsumerExampleRejectsBadArguments() throws Exception {
        assertRejected("KafkaConsumerExample", true, "--nope");
        assertRejected("KafkaConsumerExample", true, "--topic");
        assertRejected("KafkaConsumerExample", true, "--topic", "t", "stray");
        assertRejected("KafkaConsumerExample", true, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void kafkaConsumerWithObjectExampleRejectsBadArguments() throws Exception {
        assertRejected("KafkaConsumerWithObjectExample", true, "--nope");
        assertRejected("KafkaConsumerWithObjectExample", true, "--topic");
        assertRejected("KafkaConsumerWithObjectExample", true, "--topic", "t", "stray");
        assertRejected("KafkaConsumerWithObjectExample", true, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void consumersSubscribeToTheTopic() {
        Options o = new Options("localhost:1", "my-topic", "g");
        try (var c = new KafkaConsumerExample(o).createConsumer()) {
            assertEquals(java.util.Set.of("my-topic"), c.subscription());
        }
        try (var c = new KafkaConsumerWithObjectExample(o).createConsumer()) {
            assertEquals(java.util.Set.of("my-topic"), c.subscription());
        }
    }

    @Test
    void producersUseTheTopicAndBrokers() throws Exception {
        Options o = new Options("h:1,h:2", "my-topic", null);
        assertEquals("h:1,h:2", new KafkaProducerExample(o).producerProperties().get("bootstrap.servers"));
        assertEquals("h:1,h:2", new KafkaProducerWithObjectExample(o).producerProperties().get("bootstrap.servers"));
        assertEquals("localhost:9092,localhost:9093,localhost:9094",
                new KafkaProducerExample().producerProperties().get("bootstrap.servers"));

        var p1 = new org.apache.kafka.clients.producer.MockProducer<>(true, null,
                new org.apache.kafka.common.serialization.LongSerializer(),
                new org.apache.kafka.common.serialization.StringSerializer());
        new KafkaProducerExample(o).runProducerSync(p1, 2);
        assertEquals(2, p1.history().size());
        p1.history().forEach(r -> assertEquals("my-topic", r.topic()));

        var p2 = new org.apache.kafka.clients.producer.MockProducer<>(true, null,
                new org.apache.kafka.common.serialization.LongSerializer(),
                new org.apache.kafka.common.serialization.StringSerializer());
        new KafkaProducerExample(o).runProducerAsync(p2, 2);
        p2.history().forEach(r -> assertEquals("my-topic", r.topic()));

        var p3 = new org.apache.kafka.clients.producer.MockProducer<Long, com.dch.tutorial.kafka.model.User>(true,
                null, new org.apache.kafka.common.serialization.LongSerializer(),
                new com.dch.tutorial.kafka.serializer.UserSerializer());
        new KafkaProducerWithObjectExample(o).runProducerSync(p3, 2);
        assertEquals(2, p3.history().size());
        p3.history().forEach(r -> assertEquals("my-topic", r.topic()));
    }
}
