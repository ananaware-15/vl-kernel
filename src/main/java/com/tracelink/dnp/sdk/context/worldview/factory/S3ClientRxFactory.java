package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.schema.SchemaValidator;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory {

    Class<?> clientClass = S3ClientRx.class;

    @Override
    public S3ClientRx createClient(EventHeaders eventHeaders,
                                  AwsClientConfiguration clientConfig,
                                  SchemaValidator schemaValidator,
                                  ContextLogger contextLogger) {

        S3Client awsS3Client = S3Client.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        S3AsyncClient awsS3AsyncClient = S3AsyncClient.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        S3ClientRx s3ClientRx = new S3ClientRxImpl(
                eventHeaders.dataSpace(),
                eventHeaders.appName(),
                awsS3Client,
                awsS3AsyncClient,
                clientConfig,
                contextLogger,
                schemaValidator);

        return s3ClientRx;
    }

    @Override
    public Class<?> getClientClass() {
        return clientClass;
    }
}
