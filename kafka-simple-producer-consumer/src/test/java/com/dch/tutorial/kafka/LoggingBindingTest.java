package com.dch.tutorial.kafka;

import ch.qos.logback.classic.LoggerContext;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Fails when SLF4J has no Logback provider bound, which silently turns logging off.
 */
class LoggingBindingTest {

    @Test
    void slf4jIsBoundToLogback() {
        assertInstanceOf(LoggerContext.class, LoggerFactory.getILoggerFactory());
    }
}
