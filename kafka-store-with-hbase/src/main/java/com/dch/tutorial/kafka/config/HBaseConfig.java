package com.dch.tutorial.kafka.config;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;

import java.io.IOException;

/**
 * Configuration to create HBase connection.
 *
 * @author David.Christianto
 */
public class HBaseConfig {

    private static Connection connection;

    /**
     * @return An open connection.
     * @throws IOException When HBase can't be reached.
     */
    public static synchronized Connection getConnection() throws IOException {
        if (connection == null || connection.isClosed()) {
            try {
                connection = ConnectionFactory.createConnection(HBaseConfiguration.create());
            } catch (IOException e) {
                throw new IOException("HBase is not running. " + e.getMessage(), e);
            }
        }
        return connection;
    }

    /**
     * Close the shared connection, if any.
     */
    public static synchronized void close() throws IOException {
        if (connection != null) {
            connection.close();
            connection = null;
        }
    }
}
