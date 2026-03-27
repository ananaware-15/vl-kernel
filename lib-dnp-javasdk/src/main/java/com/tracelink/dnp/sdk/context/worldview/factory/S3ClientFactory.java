package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.wv.utils.common.schema.SchemaType;
import software.amazon.awssdk.services.s3.S3AsyncClient;

/**
 * Factory class for creating non-rx S3Client
 */
public class S3ClientFactory extends ClientFactory implements S3CoreClientFactory {
    S3ClientBuilder s3ClientBuilder;

    /**
     * An S3ClientBuilder instance
     * @param s3ClientBuilder the builder to use to construct the S3Client
     */
    public S3ClientFactory(S3ClientBuilder s3ClientBuilder) {
        super(s3ClientBuilder);
        this.s3ClientBuilder = s3ClientBuilder;
    }

    /**
     * Create the S3Client
     * @return S3Client
     */
    @Override
    public S3Client createClient() {
        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientImpl.class, s3ClientBuilder.getModuleContext());

        software.amazon.awssdk.services.s3.S3Client awsS3Client = SYNC_CLIENT_MAP.computeIfAbsent(
                awsClientConfiguration,
                this::createS3Client);
        S3AsyncClient awsS3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3AsyncClient);

        return s3ClientBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                .withAwsClientConfiguration(this.awsClientConfiguration)
                .withS3Client(awsS3Client)
                .withS3AsyncClient(awsS3AsyncClient)
                .withMessageClient(this.s3ClientBuilder.getMessageClient())
                .build();
    }

    /**
     * Create the S3Client
     * @return S3Client
     */
    public S3Client createClientNoPolicyClient() {
        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientRxImpl.class, s3ClientBuilder.getModuleContext());

        software.amazon.awssdk.services.s3.S3Client awsS3Client =
                SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Client);
        S3AsyncClient awsS3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3AsyncClient);

        return s3ClientBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                .withAwsClientConfiguration(this.awsClientConfiguration)
                .withS3Client(awsS3Client)
                .withS3AsyncClient(awsS3AsyncClient)
                .withMessageClient(this.s3ClientBuilder.getMessageClient())
                .withSolutionClient(this.s3ClientBuilder.getSolutionClient())
                .buildNoPolicyClient();
    }
}
