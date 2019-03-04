package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.api.context.SQSClient;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.utils.Utils;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
import  software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import java.io.File;
import java.util.List;

/**
 * Access client for SQS calls
 */
public class TLSqsClient implements SQSClient {

    private static SqsClient sqsClient;

    /**
     * Create a new SQSClient
     */
    public TLSqsClient() {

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
    public List<Message> getMessage(ReceiveMessageRequest receiveMessageRequest) throws HttpCodedException {
        return sqsClient.receiveMessage(receiveMessageRequest).messages();
    }

    @Override
    public void deleteMessage(DeleteMessageRequest deleteMessageRequest) {
        sqsClient.deleteMessage(deleteMessageRequest);
    }
}
