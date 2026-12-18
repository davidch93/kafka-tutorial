package com.dch.tutorial.kafka;

import org.apache.hadoop.hbase.ClusterId;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * hbase-protocol is generated against protobuf 2.5. The HBase client needs protobuf-java at runtime
 * (Admin calls fail with NoClassDefFoundError: com/google/protobuf/RpcChannel without it).
 */
class HBaseProtobufTest {

    @Test
    void protobufRpcClassesAreOnTheClasspath() {
        assertDoesNotThrow(() -> Class.forName("com.google.protobuf.RpcChannel"));
        assertDoesNotThrow(() -> Class.forName("com.google.protobuf.BlockingRpcChannel"));
        assertDoesNotThrow(() -> Class.forName("org.apache.hadoop.hbase.client.Admin")
                .getMethod("coprocessorService"));
    }

    @Test
    void clusterIdSurvivesAProtobufRoundTrip() throws Exception {
        String id = UUID.randomUUID().toString();

        ClusterId back = ClusterId.parseFrom(new ClusterId(id).toByteArray());

        assertEquals(id, back.toString());
    }
}
