package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.Arrays;
import java.util.Set;

public class S3ClientFactory extends ClientFactory {

    public S3ClientFactory(ContextLogger contextLogger,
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
    public S3Client createClient() {

        loadClients(vertx, contextLogger, moduleContext, eventHeaders.dataSpace());

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientImpl.class, eventHeaders.appName());

        // isLinking ON for module? If yes, get the list of object types where linking is OFF
        boolean isLinkingOn = moduleContext.isLinking();
        Set<String> linkingOffObjectTypes = moduleContext.getLinkingOff();

        return new S3ClientImpl(
                vertx,
                eventHeaders,
                clientConfig,
                (software.amazon.awssdk.services.s3.S3Client)
                        coreClients.get(software.amazon.awssdk.services.s3.S3Client.class),
                (S3AsyncClient) coreClients.get(S3AsyncClient.class),
                s3MetricRegistry,
                awsHub.getSchemaValidator(),
                contextLogger,
                isLinkingOn,
                linkingOffObjectTypes);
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
