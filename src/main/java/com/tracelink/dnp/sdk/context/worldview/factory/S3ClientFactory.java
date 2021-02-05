package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.Arrays;
import java.util.Set;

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
        super.clientClasses = Arrays.asList(software.amazon.awssdk.services.s3.S3Client.class, S3AsyncClient.class);
    }

    /**
     * Create the S3Client
     * @return S3Client
     */
    @Override
    public S3Client createClient() {
        loadClients(s3ClientBuilder.getContextLogger(),
                    s3ClientBuilder.getDnpHeaderData().getDataSpace());

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientImpl.class, s3ClientBuilder.getDnpHeaderData().getAppName());

        software.amazon.awssdk.services.s3.S3Client awsS3Client =
                (software.amazon.awssdk.services.s3.S3Client) coreClients.get(
                        software.amazon.awssdk.services.s3.S3Client.class);
        S3AsyncClient awsS3AsyncClient = (S3AsyncClient) coreClients.get(S3AsyncClient.class);

        TLCustomizationCache.getInstance().init(this.awsHub.getSchemaValidator());

        return s3ClientBuilder.withS3MetricRegistry(s3MetricRegistry)
                              .withSchemaValidator(this.awsHub.getSchemaValidator())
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
