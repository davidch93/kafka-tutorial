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
    void consumerUsesTheOptions() {
        java.util.Properties p = UserConsumer.consumerProperties(new Options("h:1", "t", "g"));
        assertEquals("h:1", p.get("bootstrap.servers"));
        assertEquals("g", p.get("group.id"));
        assertEquals("UserConsumer",
                UserConsumer.consumerProperties(Options.defaults(UserConsumer.DEFAULT_GROUP)).get("group.id"));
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
    void userProducerRejectsBadArguments() throws Exception {
        assertRejected("UserProducer", false, "--nope");
        assertRejected("UserProducer", false, "--topic");
        assertRejected("UserProducer", false, "--topic", "t", "stray");
        assertRejected("UserProducer", false, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void userConsumerRejectsBadArguments() throws Exception {
        assertRejected("UserConsumer", true, "--nope");
        assertRejected("UserConsumer", true, "--topic");
        assertRejected("UserConsumer", true, "--topic", "t", "stray");
        assertRejected("UserConsumer", true, "--bootstrap-servers", "--topic", "t");
    }

    @Test
    void consumerSubscribesToTheTopic() {
        try (var c = UserConsumer.createConsumer(new Options("localhost:1", "my-topic", "g"))) {
            assertEquals(java.util.Set.of("my-topic"), c.subscription());
        }
    }

    @Test
    void producerUsesTheTopicAndBrokers() throws Exception {
        Options o = new Options("h:1,h:2", "my-topic", null);
        assertEquals("h:1,h:2", new UserProducer(o).producerProperties().get("bootstrap.servers"));
        assertEquals("localhost:9092,localhost:9093,localhost:9094",
                new UserProducer().producerProperties().get("bootstrap.servers"));

        var producer = new org.apache.kafka.clients.producer.MockProducer<Long, com.dch.tutorial.kafka.model.User>(
                true, null, new org.apache.kafka.common.serialization.LongSerializer(),
                new com.dch.tutorial.kafka.serializer.UserSerializer());
        com.dch.tutorial.kafka.model.User u = new com.dch.tutorial.kafka.model.User();
        u.setId(1L);
        new UserProducer(o).runProducerSync(producer, java.util.List.of(u));
        assertEquals("my-topic", producer.history().get(0).topic());
    }
}
