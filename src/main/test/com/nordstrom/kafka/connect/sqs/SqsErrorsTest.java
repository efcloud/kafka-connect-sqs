package com.nordstrom.kafka.connect.sqs;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException;
import software.amazon.awssdk.services.sqs.model.SqsException;
import software.amazon.awssdk.services.sts.model.StsException;

import java.net.ConnectException;
import java.net.UnknownHostException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SqsErrorsTest {

    static AwsServiceException serviceError(int status, String code) {
        return SqsException.builder()
                .statusCode(status)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).build())
                .build();
    }

    @Test
    void networkFailuresAndTimeoutsAreRetriable() {
        assertTrue(SqsErrors.isRetriable(SdkClientException.create("Unable to execute HTTP request", new ConnectException("Connection refused"))));
        assertTrue(SqsErrors.isRetriable(SdkClientException.create("Unable to execute HTTP request", new UnknownHostException("sqs.eu-west-1.amazonaws.com"))));
        assertTrue(SqsErrors.isRetriable(ApiCallTimeoutException.create(1000)));
        // A credential refresh that couldn't reach STS.
        assertTrue(SqsErrors.isRetriable(SdkClientException.create("Unable to load credentials",
                SdkClientException.create("Unable to execute HTTP request", new ConnectException("sts")))));
    }

    @Test
    void missingCredentialsAreNotRetriable() {
        // The default chain found no base credentials: no network cause, so retrying won't help.
        assertFalse(SqsErrors.isRetriable(SdkClientException.create(
                "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain")));
    }

    @Test
    void serviceErrorsUnderAClientFailureCountAsThemselves() {
        StsException throttled = (StsException) StsException.builder().statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("Throttling").build()).build();
        StsException denied = (StsException) StsException.builder().statusCode(403)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build()).build();
        assertTrue(SqsErrors.isRetriable(SdkClientException.create("Unable to load credentials", throttled)));
        assertFalse(SqsErrors.isRetriable(SdkClientException.create("Unable to load credentials", denied)));
    }

    @Test
    void serverErrorsAndThrottlingAreRetriable() {
        assertTrue(SqsErrors.isRetriable(serviceError(500, "InternalError")));
        assertTrue(SqsErrors.isRetriable(serviceError(503, "ServiceUnavailable")));
        assertTrue(SqsErrors.isRetriable(serviceError(400, "ThrottlingException")));
        assertTrue(SqsErrors.isRetriable(serviceError(429, "TooManyRequests")));
        assertTrue(SqsErrors.isRetriable(serviceError(400, "KmsThrottled")));
    }

    @Test
    void permanentFailuresAreNotRetriable() {
        assertFalse(SqsErrors.isRetriable(serviceError(403, "AccessDenied")));
        assertFalse(SqsErrors.isRetriable(QueueDoesNotExistException.builder().statusCode(400).build()));
        assertFalse(SqsErrors.isRetriable(new IllegalArgumentException("bad url")));
    }

    @Test
    void plainServiceResponsesUseTheirStatus() {
        // A container metadata endpoint's 503 during a credential refresh is not an AWS service error.
        SdkServiceException unavailable = SdkServiceException.builder().statusCode(503).build();
        SdkServiceException forbidden = SdkServiceException.builder().statusCode(403).build();
        assertTrue(SqsErrors.isRetriable(SdkClientException.create("Failed to load credentials from metadata service", unavailable)));
        assertFalse(SqsErrors.isRetriable(SdkClientException.create("Failed to load credentials from metadata service", forbidden)));
    }

    @Test
    void credentialChainFailuresAreRecognised() {
        assertTrue(SqsErrors.isCredentialChainFailure(SdkClientException.create(
                "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain")));
        assertFalse(SqsErrors.isCredentialChainFailure(SdkClientException.create("Unable to execute HTTP request")));
    }
}
