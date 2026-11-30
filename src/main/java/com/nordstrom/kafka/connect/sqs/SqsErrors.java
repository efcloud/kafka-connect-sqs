package com.nordstrom.kafka.connect.sqs;

import java.io.IOException;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;

/**
 * Decides which AWS SDK failures are transient, so the tasks can hand them to Kafka Connect as
 * {@link org.apache.kafka.connect.errors.RetriableException} instead of failing permanently.
 */
final class SqsErrors {

  /** How long to wait before Kafka Connect retries a call that failed with a transient error. */
  static final long RETRY_BACKOFF_MS = 5000L;

  /** KMS throttling on an encrypted queue: transient, but not among the SDK's throttling codes. */
  private static final String KMS_THROTTLED = "KmsThrottled";

  private SqsErrors() {
  }

  /**
   * Transient: throttling (including KMS), 5xx responses, timeouts, and client-side failures caused
   * by the network (an IOException underneath, e.g. a connection error or STS being unreachable
   * during a credential refresh). Anything else will not fix itself by retrying: access denied, a
   * missing queue, or a client-side failure with no network cause, such as no credentials at all.
   */
  static boolean isRetriable(Throwable e) {
    if (e instanceof AwsServiceException) {
      return isRetriableResponse((AwsServiceException) e);
    }
    if (!(e instanceof SdkClientException)) {
      return false;
    }
    // A client-side failure wraps what went wrong; its causes tell a network problem from a
    // configuration one. A service error among them (STS throttled while assuming the role) counts
    // as that error.
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof ApiCallTimeoutException || cause instanceof ApiCallAttemptTimeoutException
          || cause instanceof IOException) {
        return true;
      }
      if (cause instanceof AwsServiceException) {
        return isRetriableResponse((AwsServiceException) cause);
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  private static boolean isRetriableResponse(AwsServiceException e) {
    return e.isThrottlingException()
        || (e.awsErrorDetails() != null && KMS_THROTTLED.equals(e.awsErrorDetails().errorCode()))
        || e.statusCode() >= 500;
  }
}
