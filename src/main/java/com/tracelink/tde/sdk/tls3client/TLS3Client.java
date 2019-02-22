package com.tracelink.tde.sdk.tls3client;

import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.exceptions.HttpCodedException;

public class TLS3Client implements S3Client {

    @Override
    public byte[] getObject(String bucketName, String path) throws HttpCodedException {
        return new byte[0];
    }

    @Override
    public void putObject(String bucketName, String path, byte[] bytes) throws HttpCodedException {

    }
}
