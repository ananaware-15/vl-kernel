package com.tracelink.tde.sdk.tls3client;

import com.tracelink.tde.api.context.S3Client;

public class TLS3ClientRegistry {

    private static S3Client s3Client = null;

    public static S3Client getClient() {
        return s3Client;
    }

    public static void setS3Client(S3Client s3Client) {
        TLS3ClientRegistry.s3Client = s3Client;
    }

}
