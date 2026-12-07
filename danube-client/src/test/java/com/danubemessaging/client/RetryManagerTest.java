package com.danubemessaging.client;

import com.danubemessaging.client.internal.retry.RetryManager;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RetryManagerTest {

    @Test
    void exponentialBackoffBoundsAndCap() {
        RetryManager rm = new RetryManager(5, 100, 1_000);

        for (int i = 0; i < 20; i++) {
            Duration d0 = rm.calculateBackoff(0);
            assertTrue(d0.toMillis() >= 50 && d0.toMillis() <= 100,
                    "attempt 0 out of range: " + d0.toMillis());

            Duration d1 = rm.calculateBackoff(1);
            assertTrue(d1.toMillis() >= 100 && d1.toMillis() <= 200,
                    "attempt 1 out of range: " + d1.toMillis());

            Duration d3 = rm.calculateBackoff(3);
            assertTrue(d3.toMillis() >= 400 && d3.toMillis() <= 800,
                    "attempt 3 out of range: " + d3.toMillis());

            Duration d10 = rm.calculateBackoff(10);
            assertTrue(d10.toMillis() >= 500 && d10.toMillis() <= 1_000,
                    "attempt 10 should cap at maxBackoffMs: " + d10.toMillis());

            Duration d100 = rm.calculateBackoff(100);
            assertTrue(d100.toMillis() >= 500 && d100.toMillis() <= 1_000,
                    "large attempt must not overflow: " + d100.toMillis());
        }
    }

    @Test
    void retryableAndUnrecoverableStatusCodes() {
        RetryManager rm = new RetryManager(0, 0, 0);
        assertEquals(5, rm.maxRetries());

        assertTrue(rm.isRetryable(new StatusRuntimeException(Status.UNAVAILABLE)));
        assertTrue(rm.isRetryable(new StatusRuntimeException(Status.DEADLINE_EXCEEDED)));
        assertTrue(rm.isRetryable(new StatusRuntimeException(Status.RESOURCE_EXHAUSTED)));
        assertFalse(rm.isRetryable(new StatusRuntimeException(Status.INVALID_ARGUMENT)));

        Throwable wrapped = new RuntimeException("outer",
                new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("not ready")));
        assertTrue(rm.isUnrecoverable(wrapped));
        assertEquals(Status.Code.FAILED_PRECONDITION, RetryManager.statusCode(wrapped));
        assertEquals(Status.Code.UNIMPLEMENTED,
                RetryManager.statusCode(new StatusRuntimeException(Status.UNIMPLEMENTED)));
    }

    @Test
    void insertsProxyHeaderOnlyWhenEnabled() {
        Metadata mdNoProxy = new Metadata();
        RetryManager.insertProxyHeader(mdNoProxy, "http://10.0.0.1:6650", false);
        assertNull(mdNoProxy.get(Metadata.Key.of("x-danube-broker-url", Metadata.ASCII_STRING_MARSHALLER)));

        Metadata mdProxy = new Metadata();
        RetryManager.insertProxyHeader(mdProxy, "http://10.0.0.1:6650", true);
        assertEquals("http://10.0.0.1:6650",
                mdProxy.get(Metadata.Key.of("x-danube-broker-url", Metadata.ASCII_STRING_MARSHALLER)));
    }
}

