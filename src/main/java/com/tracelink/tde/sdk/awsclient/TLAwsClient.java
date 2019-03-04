package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.context.SQSClient;

public class TLAwsClient implements AWSClient {

    @Override
    public S3Client s3Client() {
        return TLS3ClientRegistry.getClient();
    }

    @Override
    public SQSClient sqsClient() {
        return TLSqsClientRegistry.getClient();
    }
}
