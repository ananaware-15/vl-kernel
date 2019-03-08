package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.api.context.SQSClient;

public class TLSqsClientRegistry {

    private static SQSClient sqsClient = null;

    public static SQSClient getClient() {
        return sqsClient;
    }

    public static void setSqsClient(SQSClient sqsClient) {
        TLSqsClientRegistry.sqsClient = sqsClient;
    }
}
