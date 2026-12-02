package com.nordstrom.kafka.connect.sqs;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;

import java.net.ConnectException;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SqsRetryPolicyTest {

    static final SdkClientException NO_CREDENTIALS = SdkClientException.create(
            "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain");

    @Test
    void credentialChainFailuresAreRetriedWithinTheWindowThenFail() {
        AtomicLong now = new AtomicLong(1_000);
        SqsRetryPolicy policy = new SqsRetryPolicy(now::get);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
        now.addAndGet(SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS - 1);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
        now.addAndGet(1);
        assertFalse(policy.shouldRetry(NO_CREDENTIALS));
    }

    @Test
    void theWindowWorksWhenTheClockIsNegative() {
        // A monotonic clock has an arbitrary origin, so its readings can be negative.
        AtomicLong now = new AtomicLong(-SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS * 3);
        SqsRetryPolicy policy = new SqsRetryPolicy(now::get);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
        now.addAndGet(SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS - 1);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
        now.addAndGet(1);
        assertFalse(policy.shouldRetry(NO_CREDENTIALS));
    }

    @Test
    void aSuccessStartsANewWindow() {
        AtomicLong now = new AtomicLong(1_000);
        SqsRetryPolicy policy = new SqsRetryPolicy(now::get);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
        now.addAndGet(SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS - 1);
        policy.succeeded();
        now.addAndGet(SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS - 1);
        assertTrue(policy.shouldRetry(NO_CREDENTIALS));
    }

    @Test
    void transientErrorsAreAlwaysRetriedAndOthersNever() {
        AtomicLong now = new AtomicLong(1_000);
        SqsRetryPolicy policy = new SqsRetryPolicy(now::get);
        now.addAndGet(SqsRetryPolicy.CREDENTIAL_RETRY_WINDOW_MS * 10);
        assertTrue(policy.shouldRetry(SdkClientException.create("Unable to execute HTTP request", new ConnectException("refused"))));
        assertFalse(policy.shouldRetry(new IllegalArgumentException("bad url")));
    }
}
