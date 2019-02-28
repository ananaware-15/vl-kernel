package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.api.context.SQSClient;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.utils.Utils;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.io.File;

/**
 * Access client for SQS calls
 */
public class TLSqsClient implements SQSClient {

    private static SqsAsyncClient sqsAsyncClient;
    private String queryURL = "https://sqs.us-east-1.amazonaws.com/784305890469/TigerPlatformQueue";

     /**
     * Create a new SQSClient
     */
    public TLSqsClient() {

        // Try to determine the credentials file
        File creds = Utils.findAwsCredentials();
        ProfileFile profileFile = ProfileFile.builder()
                .content(creds.toPath())
                .type(Type.CREDENTIALS)
                .build();

        final ProfileCredentialsProvider cred = ProfileCredentialsProvider.builder()
                .profileFile(profileFile)
                .build();

        sqsAsyncClient = SqsAsyncClient.builder()
                                .credentialsProvider(cred).region(Region.US_EAST_1).build();
    }

    public SqsAsyncClient getClient() {
        return sqsAsyncClient;
    }

    private HttpCodedException mapException(Throwable error) {
        return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, error);
    }

    private ReceiveMessageRequest receiveMessageRequest() {

        return ReceiveMessageRequest.builder()
                                        .queueUrl(queryURL)
                                        .maxNumberOfMessages(100)
                                        .waitTimeSeconds(20)
                                        .build();

        //return ReceiveMessageRequest.builder().attributeNames().queueUrl(queryURL);

    }

}
