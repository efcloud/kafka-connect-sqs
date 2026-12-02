package com.nordstrom.kafka.connect.sqs;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Decides, per task, whether a failed SQS call should be retried. Transient errors (see
 * {@link SqsErrors#isRetriable}) always are. A credential-chain failure can't be told apart from
 * an outage of the endpoint the credentials come from, so it is retried for a while and then
 * fails the task: an outage recovers within the window, missing credentials don't.
 */
final class SqsRetryPolicy {

  /** How long credential-chain failures are retried before the task fails. */
  static final long CREDENTIAL_RETRY_WINDOW_MS = TimeUnit.MINUTES.toMillis(5);

  /** Milliseconds from a monotonic source, so a wall-clock step can't stretch or cut the window. */
  private final LongSupplier clock;
  /** Whether a run of credential-chain failures is in progress, and when it started. */
  private boolean credentialFailing;
  private long credentialFailuresSince;

  SqsRetryPolicy() {
    this(() -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()));
  }

  SqsRetryPolicy(LongSupplier clock) {
    this.clock = clock;
  }

  boolean shouldRetry(Throwable e) {
    if (SqsErrors.isRetriable(e)) {
      return true;
    }
    if (!SqsErrors.isCredentialChainFailure(e)) {
      return false;
    }
    long now = clock.getAsLong();
    if (!credentialFailing) {
      credentialFailing = true;
      credentialFailuresSince = now;
    }
    return now - credentialFailuresSince < CREDENTIAL_RETRY_WINDOW_MS;
  }

  /** A call succeeded: credentials work again, so the next credential failure starts a new window. */
  void succeeded() {
    credentialFailing = false;
  }
}
