package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.Map;

public class AwsHub {

    private static final Map<String, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private static final Map<String, S3Client> S3CLIENT_MAP = Maps.newConcurrentMap();

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;


    /**
     * AwsHub Constructor
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     */
    private AwsHub(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
    }

    /**
     * Static Factory for AwsHub.
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHub. This is just a control container to manage AWS clients.
     */
    public static AwsHub getInstance(ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();
        if (!CONCURRENT_HUBMAP.containsKey(module)) {
            CONCURRENT_HUBMAP.put(module, new AwsHub(contextLogger, moduleContext));
        }
        return CONCURRENT_HUBMAP.get(module);
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     *
     * @param eventHeaders Event specific context*
     * @return {@link S3Client}
     */
    public S3Client getS3Client(EventHeaders eventHeaders) {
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

            // init worldview s3 client
            S3Client s3 = new S3ClientImpl(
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
