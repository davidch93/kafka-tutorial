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

    public static Connection getConnection() {
        try {
            if (connection == null || connection.isClosed()) {
                Configuration config = HBaseConfiguration.create();
                connection = ConnectionFactory.createConnection(config);
            }
        } catch (IOException e) {
            System.out.println("HBase is not running." + e.getMessage());
        }
        return connection;
    }
}
