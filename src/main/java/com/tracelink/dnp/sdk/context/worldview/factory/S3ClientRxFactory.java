package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Arrays;

/**
 * Factory class for creating rx S3Client
 */
public class S3ClientRxFactory extends ClientFactory {

    public S3ClientRxFactory(ContextLogger contextLogger,
                             EventHeaders eventHeaders,
                             ModuleContext moduleContext,
                             Vertx vertx) {
        super(contextLogger, eventHeaders, moduleContext, vertx);
        super.clientClasses = Arrays.asList(software.amazon.awssdk.services.s3.S3Client.class, S3AsyncClient.class);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public S3ClientRx createClient() {

        loadClients(vertx, contextLogger, moduleContext, eventHeaders.dataSpace());

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientRxImpl.class, eventHeaders.appName());

        return new S3ClientRxImpl(
                vertx,
                eventHeaders,
                clientConfig,
                (S3Client) coreClients.get(S3Client.class),
                (S3AsyncClient) coreClients.get(S3AsyncClient.class),
                s3MetricRegistry,
                awsHub.getSchemaValidator(),
                contextLogger);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public <T> T createCoreClient(Class<T> clientClass) {
        if (clientClass == software.amazon.awssdk.services.s3.S3Client.class) {
            return clientClass.cast(software.amazon.awssdk.services.s3.S3Client.builder()
                    .credentialsProvider(clientConfig.getCredentialsProvider())
                    .overrideConfiguration(clientConfig.getClientOverrides())
                    .region(clientConfig.getRegion())
                    .build());
        } else if (clientClass == S3AsyncClient.class) {
            return clientClass.cast(S3AsyncClient.builder()
                    .credentialsProvider(clientConfig.getCredentialsProvider())
                    .overrideConfiguration(clientConfig.getClientOverrides())
                    .region(clientConfig.getRegion())
                    .build());
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }
}
