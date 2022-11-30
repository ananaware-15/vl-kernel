package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;
import java.util.concurrent.ConcurrentMap;

public interface S3CoreClientFactory {
    ConcurrentMap<AwsClientConfiguration, S3AsyncClient> ASYNC_CLIENT_MAP = Maps.newConcurrentMap();
    ConcurrentMap<AwsClientConfiguration, S3Client> SYNC_CLIENT_MAP = Maps.newConcurrentMap();

    /**
     * Create synchronous S3 client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3Client
     */
    default S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        return S3Client.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Create asynchronous S3 Client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3AsyncClient
     */
    default S3AsyncClient createS3AsyncClient(AwsClientConfiguration awsClientConfiguration) {
        return S3AsyncClient.builder()
                .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                        .connectionAcquisitionTimeout(Duration.ofSeconds(60)))
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }
}
