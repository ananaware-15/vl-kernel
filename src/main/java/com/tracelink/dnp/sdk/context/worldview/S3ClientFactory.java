package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;

public class S3ClientFactory {

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    private S3ClientFactory(ModuleContext moduleContext, ContextLogger contextLogger) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
    }

    /**
     * Static Factory to get an instance of AwsClient
     * @param reactiveTypeFlag Enum to determine "Rx-ness" of client {@link ReactiveTypeFlag}
     * @param eventHeaders  EventHeaders object to provide Event context for preconfiguration of Client.
     *                      {@link EventHeaders}
     * @param moduleContext
     *                      ModuleContext object to provide Module context for preconfiguration of Client.
     *                      {@link ModuleContext}
     * @param contextLogger Shared ContextLogger {link @ContextLogger}
     * @return returns an AwsClient object.
     */
    public static AwsClient getClientInstance(
            ReactiveTypeFlag reactiveTypeFlag, EventHeaders eventHeaders,
            ContextLogger contextLogger, ModuleContext moduleContext) {


        S3ClientsCache s3Clients = S3ClientsCache.getInstance();
        S3ClientFactory factory = new S3ClientFactory(moduleContext, contextLogger);
        String cacheKey = factory.clientConfig.getRegion() + "::" +  eventHeaders.dataSpace() + "::" + reactiveTypeFlag;

        AwsClient client = s3Clients.getClient(cacheKey);

        if (client != null) {
            return client;
        }

        if (reactiveTypeFlag == ReactiveTypeFlag.NON_RX) {
            contextLogger.info("Creating Non-Rx S3Client");
            client = new S3ClientImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    factory.clientConfig,
                    factory.contextLogger);
        } else {
            contextLogger.info("Creating Rx S3Client");
            client = new S3ClientRxImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    factory.clientConfig,
                    factory.contextLogger);
        }
        s3Clients.putClient(cacheKey, client);
        return client;
    }
}

