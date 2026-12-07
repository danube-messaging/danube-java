package com.danubemessaging.client;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ProducerHashTest {

    @Test
    void fnv1aHashMatchesReferenceValues() {
        // Known 64-bit FNV-1a vectors (unsigned hex)
        assertEquals(0xcbf29ce484222325L, Producer.fnv1aHash(""));
        assertEquals(0xaf63dc4c8601ec8cL, Producer.fnv1aHash("a"));
        assertEquals(0x85944171f73967e8L, Producer.fnv1aHash("foobar"));
    }

    @Test
    void partitionIndexUsesUnsignedRemainder() {
        String[] keys = {
            "order-1", "user-42", "foobar", "alpha", "beta", "gamma",
            "key-0", "key-1", "key-2", "key-3", "key-4", "key-5",
            "key-6", "key-7", "key-8", "key-9", "key-10", "key-11"
        };
        int partitions = 3;

        boolean sawNegativeLong = false;
        for (String key : keys) {
            long hash = Producer.fnv1aHash(key);
            if (hash < 0) {
                sawNegativeLong = true;
            }
            int expected = (int) Long.remainderUnsigned(hash, partitions);
            int actual = Producer.partitionIndexForKey(key, partitions);
            assertEquals(expected, actual, "Mismatch for key=" + key);
            assertTrue(actual >= 0 && actual < partitions);
        }
        assertTrue(sawNegativeLong, "Test keys must exercise hashes with high bit set");
    }
}
