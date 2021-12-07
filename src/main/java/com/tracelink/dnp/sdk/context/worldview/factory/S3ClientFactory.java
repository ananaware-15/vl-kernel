package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.wv.utils.schema.SchemaType;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.Arrays;

/**
 * Factory class for creating non-rx S3Client
 */
public class S3ClientFactory extends ClientFactory {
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
        var coreClients = loadClients(this,
                awsHub,
                s3ClientBuilder.getContextLogger(),
                s3ClientBuilder.getDnpHeaderData().getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(software.amazon.awssdk.services.s3.S3Client.class, S3AsyncClient.class)
        );

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientImpl.class, s3ClientBuilder.getModuleContext());

        software.amazon.awssdk.services.s3.S3Client awsS3Client =
                (software.amazon.awssdk.services.s3.S3Client) coreClients.get(
                        software.amazon.awssdk.services.s3.S3Client.class);
        S3AsyncClient awsS3AsyncClient = (S3AsyncClient) coreClients.get(S3AsyncClient.class);

        return s3ClientBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                .withAwsClientConfiguration(this.awsClientConfiguration)
                .withS3Client(awsS3Client)
                .withS3AsyncClient(awsS3AsyncClient)
                .withMessageClient(this.s3ClientBuilder.getMessageClient())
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
                    .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                    .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                    .region(awsClientConfiguration.getRegion())
                    .build());
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }
}
