package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.Map;

public class AwsHubRx {

    private static final Map<String, AwsHubRx> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private static final Map<String, S3ClientRx> S3CLIENT_MAP = Maps.newConcurrentMap();

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    private AwsHubRx(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.contextLogger = contextLogger;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
    }

    /**
     * Static Factory for AwsHubRx.
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHubRx. This is just a control container to manage AWS clients.
     */
    public static AwsHubRx getInstance(ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();

        if (!CONCURRENT_HUBMAP.containsKey(module)) {
            CONCURRENT_HUBMAP.put(module, new AwsHubRx(contextLogger, moduleContext));
        }
        return CONCURRENT_HUBMAP.get(module);
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     *
     * @param eventHeaders Event specific context
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) {
        Region region = clientConfig.getRegion();
        String mapKey = region + eventHeaders.dataSpace();

        if (!S3CLIENT_MAP.containsKey(mapKey)) {

            // init aws s3 client
            software.amazon.awssdk.services.s3.S3Client awsS3Client =
                    software.amazon.awssdk.services.s3.S3Client.builder()
                    .credentialsProvider(clientConfig.getCredentialsProvider())
                    .overrideConfiguration(clientConfig.getClientOverrides())
                    .region(clientConfig.getRegion())
                    .build();

            // init aws s3 async client
            software.amazon.awssdk.services.s3.S3AsyncClient awsS3AsyncClient = S3AsyncClient.builder()
                    .credentialsProvider(clientConfig.getCredentialsProvider())
                    .overrideConfiguration(clientConfig.getClientOverrides())
                    .region(clientConfig.getRegion())
                    .build();

            // init worldview s3 client rx
            S3ClientRx s3 = new S3ClientRxImpl(
                    eventHeaders,
                    clientConfig,
                    awsS3Client,
                    awsS3AsyncClient,
                    contextLogger);
            S3CLIENT_MAP.put(mapKey, s3);
        }
        return S3CLIENT_MAP.get(mapKey);
    }
}
