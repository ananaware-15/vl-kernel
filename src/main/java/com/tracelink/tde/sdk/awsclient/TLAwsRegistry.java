package com.tracelink.tde.sdk.awsclient;

public class TLAwsRegistry {

    private static TLAwsClient awsClient = null;

    public static TLAwsClient getClient() {
        return awsClient;
    }

    public static void setAwsClient(TLAwsClient client) {
        awsClient = client;
    }
}
