package com.dch.tutorial.kafka;

import java.util.HashMap;
import java.util.Map;

/**
 * Command line options of an example: {@code --bootstrap-servers}, {@code --topic} and, for consumers,
 * {@code --group}. Every option takes a value and falls back to its default when absent.
 */
public final class Options {

    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094";
    public static final String DEFAULT_TOPIC = "my-failsafe-topic";

    private final String bootstrapServers;
    private final String topic;
    private final String group;

    public Options(String bootstrapServers, String topic, String group) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.group = group;
    }

    /** Options with every default, and the given default group (null for a producer). */
    public static Options defaults(String defaultGroup) {
        return new Options(DEFAULT_BOOTSTRAP_SERVERS, DEFAULT_TOPIC, defaultGroup);
    }

    public String bootstrapServers() {
        return bootstrapServers;
    }

    public String topic() {
        return topic;
    }

    public String group() {
        return group;
    }

    /**
     * Parse the arguments.
     *
     * @param args         Arguments of {@code main}.
     * @param defaultGroup Default group of a consumer, or null for a producer, which then has no {@code --group}.
     * @throws IllegalArgumentException On an unknown option, or an option without its value.
     */
    public static Options parse(String[] args, String defaultGroup) {
        final Map<String, String> values = new HashMap<>();
        values.put("--bootstrap-servers", DEFAULT_BOOTSTRAP_SERVERS);
        values.put("--topic", DEFAULT_TOPIC);
        if (defaultGroup != null) {
            values.put("--group", defaultGroup);
        }
        for (int i = 0; i < args.length; i++) {
            final String name = args[i];
            if (!values.containsKey(name)) {
                throw new IllegalArgumentException("Unknown option: " + name);
            }
            if (i + 1 >= args.length || args[i + 1].startsWith("--") || args[i + 1].isBlank()) {
                throw new IllegalArgumentException("Option " + name + " needs a value");
            }
            values.put(name, args[++i]);
        }
        return new Options(values.get("--bootstrap-servers"), values.get("--topic"), values.get("--group"));
    }

    /** Usage text of an example. A producer has no default group, and so no {@code --group}. */
    public static String usage(String mainClass, String defaultGroup) {
        return "Usage: " + mainClass + " [--bootstrap-servers <host:port,...>] [--topic <topic>]"
                + (defaultGroup != null ? " [--group <group>]" : "") + "\n"
                + "  defaults: --bootstrap-servers " + DEFAULT_BOOTSTRAP_SERVERS + ", --topic " + DEFAULT_TOPIC
                + (defaultGroup != null ? ", --group " + defaultGroup : "");
    }

    /**
     * Parse the arguments of {@code main}. On a bad argument, print the usage on stderr and exit with 2,
     * before any client is created.
     */
    public static Options parseOrExit(String[] args, String mainClass, String defaultGroup) {
        try {
            return parse(args, defaultGroup);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println(usage(mainClass, defaultGroup));
            System.exit(2);
            return null;
        }
    }
}
