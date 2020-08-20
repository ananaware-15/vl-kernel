package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.schema.SchemaValidator;
import software.amazon.awssdk.services.s3.S3AsyncClient;

public class S3ClientFactory extends ClientFactory {

    Class<?> clientClass = S3Client.class;

    /**
     * {@inheritDoc}
     */
    @Override
    public AwsClient createClient(EventHeaders eventHeaders,
                                  AwsClientConfiguration clientConfig,
                                  SchemaValidator schemaValidator,
                                  ContextLogger contextLogger) {

        software.amazon.awssdk.services.s3.S3Client awsS3Client = software.amazon.awssdk.services.s3.S3Client.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        S3AsyncClient awsS3AsyncClient = S3AsyncClient.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        S3Client s3Client = new S3ClientImpl(
                eventHeaders.dataSpace(),
                eventHeaders.appName(),
                awsS3Client,
                awsS3AsyncClient,
                clientConfig,
                contextLogger,
                schemaValidator);
        return s3Client;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Class<?> getClientClass() {
        return clientClass;
    }
}
