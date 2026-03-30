package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.wv.utils.common.schema.SchemaType;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;


/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory implements S3CoreClientFactory {
    S3ClientRxBuilder s3ClientRxBuilder;

    /**
     * An S3ClientRxBuilder instance
     *
     * @param s3ClientRxBuilder the builder to use for constructing the client
     */
    public S3ClientRxFactory(S3ClientRxBuilder s3ClientRxBuilder) {
        super(s3ClientRxBuilder);
        this.s3ClientRxBuilder = s3ClientRxBuilder;
    }

    /**
     * Create the S3ClientRx
     * @return S3ClientRx
     */
    @Override
    public S3ClientRx createClient() {
        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientRxImpl.class, s3ClientRxBuilder.getModuleContext());

        S3Client awsS3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3Client);
        S3AsyncClient awsS3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3AsyncClient);

        return s3ClientRxBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                                .withAwsClientConfiguration(this.awsClientConfiguration)
                                .withS3Client(awsS3Client)
                                .withS3AsyncClient(awsS3AsyncClient)
                                .build();
    }

    /**
     * Create the S3ClientRx
     * @return S3ClientRx
     */
    public S3ClientRx createClientNoPolicyClient() {
        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientRxImpl.class, s3ClientRxBuilder.getModuleContext());

        S3Client awsS3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3Client);
        S3AsyncClient awsS3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3AsyncClient);

        return s3ClientRxBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                .withAwsClientConfiguration(this.awsClientConfiguration)
                .withS3Client(awsS3Client)
                .withS3AsyncClient(awsS3AsyncClient)
                .withSolutionClient(this.s3ClientRxBuilder.getSolutionClient())
                .buildNoPolicyClient();
    }
}
