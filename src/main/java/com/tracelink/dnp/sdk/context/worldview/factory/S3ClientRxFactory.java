package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.schema.SchemaType;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;
import java.util.concurrent.ConcurrentMap;

/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory {
    S3ClientRxBuilder s3ClientRxBuilder;
    private static final ConcurrentMap<AwsClientConfiguration, S3AsyncClient> ASYNC_CLIENT_MAP =
            Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, S3Client> SYNC_CLIENT_MAP =
            Maps.newConcurrentMap();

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

    private S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        return S3Client.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    private S3AsyncClient createS3AsyncClient(AwsClientConfiguration awsClientConfiguration) {
        return S3AsyncClient.builder()
                .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                        .connectionAcquisitionTimeout(Duration.ofSeconds(60)))
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

}
