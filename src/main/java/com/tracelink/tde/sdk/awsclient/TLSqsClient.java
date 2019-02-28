package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.api.context.SQSClient;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.utils.Utils;
import io.reactivex.Maybe;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
//import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import  software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Access client for SQS calls
 */
public class TLSqsClient implements SQSClient {

    private static SqsClient sqsClient;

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
        sqsClient = SqsClient.builder().credentialsProvider(cred).region(Region.US_EAST_1).build();
    }

    @Override
    public List<String> getMessage(String queryURL) throws HttpCodedException {

        String queueUrl =
                sqsClient.getQueueUrl(GetQueueUrlRequest.builder()
                        .queueName("tiger-team-codepipeline-queue").build()).queueUrl();

        ReceiveMessageRequest receiveMessageRequest = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(5)
                .waitTimeSeconds(10)
                .build();


        List<Message> messages= sqsClient.receiveMessage(receiveMessageRequest).messages();

        return messages.stream().map(this::messgaeBody).collect(Collectors.toList());
    }

    private HttpCodedException mapException(Throwable error) {
        return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, error);
    }

    private String messgaeBody(Message message) {
        return message.body();
    }

}
