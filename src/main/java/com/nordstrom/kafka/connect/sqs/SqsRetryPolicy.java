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

  private final LongSupplier clock;
  /** When the current run of credential-chain failures started; negative when there is none. */
  private long credentialFailuresSince = -1;

  SqsRetryPolicy() {
    this(System::currentTimeMillis);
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
    if (credentialFailuresSince < 0) {
      credentialFailuresSince = now;
    }
    return now - credentialFailuresSince < CREDENTIAL_RETRY_WINDOW_MS;
  }

  /** A call succeeded: credentials work again, so the next credential failure starts a new window. */
  void succeeded() {
    credentialFailuresSince = -1;
  }
}
