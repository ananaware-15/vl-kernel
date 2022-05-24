package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.wv.utils.schema.SchemaType;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.time.Duration;
import java.util.concurrent.ConcurrentMap;

/**
 * Factory class for creating non-rx S3Client
 */
public class S3ClientFactory extends ClientFactory {
    S3ClientBuilder s3ClientBuilder;
    private static final ConcurrentMap<AwsClientConfiguration, S3AsyncClient> ASYNC_CLIENT_MAP =
            Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, software.amazon.awssdk.services.s3.S3Client>
            SYNC_CLIENT_MAP = Maps.newConcurrentMap();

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

    private software.amazon.awssdk.services.s3.S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        return software.amazon.awssdk.services.s3.S3Client.builder()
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
