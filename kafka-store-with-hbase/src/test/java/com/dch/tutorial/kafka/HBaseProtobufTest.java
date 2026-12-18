package com.dch.tutorial.kafka;

import org.apache.hadoop.hbase.protobuf.generated.ClusterIdProtos;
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

    /**
     * The unshaded hbase-protocol classes are generated against protobuf 2.5 and run on protobuf-java at runtime.
     */
    @Test
    void generatedProtobuf25MessageSurvivesARoundTrip() throws Exception {
        String id = UUID.randomUUID().toString();
        ClusterIdProtos.ClusterId message = ClusterIdProtos.ClusterId.newBuilder().setClusterId(id).build();

        ClusterIdProtos.ClusterId back = ClusterIdProtos.ClusterId.parseFrom(message.toByteArray());

        assertEquals(id, back.getClusterId());
    }
}
