package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaType;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Arrays;

/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory {
    S3ClientRxBuilder s3ClientRxBuilder;

    /**
     * An S3ClientRxBuilder instance
     *
     * @param s3ClientRxBuilder the builder to use for constructing the client
     */
    public S3ClientRxFactory(S3ClientRxBuilder s3ClientRxBuilder) {
        super(s3ClientRxBuilder);
        this.s3ClientRxBuilder = s3ClientRxBuilder;
        super.clientClasses = Arrays.asList(software.amazon.awssdk.services.s3.S3Client.class, S3AsyncClient.class);
    }

    /**
     * Create the S3ClientRx
     * @return S3ClientRx
     */
    @Override
    public S3ClientRx createClient() {
        loadClients(s3ClientRxBuilder.getContextLogger(),
                    s3ClientRxBuilder.getDnpHeaderData().getDataSpace());

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientRxImpl.class,  s3ClientRxBuilder.getDnpHeaderData().getAppName());

        software.amazon.awssdk.services.s3.S3Client awsS3Client =
                (software.amazon.awssdk.services.s3.S3Client) coreClients.get(S3Client.class);
        S3AsyncClient awsS3AsyncClient = (S3AsyncClient) coreClients.get(S3AsyncClient.class);

        TLCustomizationCache.getInstance().init(this.awsHub.getSchemaValidator(SchemaType.S3));
        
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
    public <T> T createCoreClient(Class<T> clientClass) {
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
