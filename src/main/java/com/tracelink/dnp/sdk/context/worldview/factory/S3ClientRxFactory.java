package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.schema.SchemaType;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;
import java.util.Arrays;

/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory implements CoreClientFactory {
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
        var coreClients = loadClients(this,
                awsHub,
                s3ClientRxBuilder.getContextLogger(),
                s3ClientRxBuilder.getDnpHeaderData().getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(software.amazon.awssdk.services.s3.S3Client.class, S3AsyncClient.class)
        );

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientRxImpl.class,  s3ClientRxBuilder.getModuleContext());

        software.amazon.awssdk.services.s3.S3Client awsS3Client =
                (software.amazon.awssdk.services.s3.S3Client) coreClients.get(S3Client.class);
        S3AsyncClient awsS3AsyncClient = (S3AsyncClient) coreClients.get(S3AsyncClient.class);

        return s3ClientRxBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                                .withAwsClientConfiguration(this.awsClientConfiguration)
                                .withS3Client(awsS3Client)
                                .withS3AsyncClient(awsS3AsyncClient)
                                .build();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public <T> T createCoreClient(Class<T> clientClass, Vertx vertx, AwsClientConfiguration awsClientConfiguration) {
        if (clientClass == software.amazon.awssdk.services.s3.S3Client.class) {
            return clientClass.cast(software.amazon.awssdk.services.s3.S3Client.builder()
                    .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                    .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                    .region(awsClientConfiguration.getRegion())
                    .build());
        } else if (clientClass == S3AsyncClient.class) {
            return clientClass.cast(S3AsyncClient.builder()
                    .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                            .connectionAcquisitionTimeout(Duration.ofSeconds(60)))
                    .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                    .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                    .region(awsClientConfiguration.getRegion())
                    .build());
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }
}
