package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import jdk.jfr.Event;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHubRx {

    private static volatile AwsHubRx INSTANCE = null;

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    private final Map<String, S3ClientRx> s3RxClientsByRegion = Maps.newHashMap();

    /**
     * AwsHub Constructor
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     *                      NOTE: This logger is static. It is not the same logger used for the clients.
     *                          This is specific to non-event/message (i.e. init) based logging
     *
     * @param moduleContext Module context
     */
    private AwsHubRx(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
    }

    /**
     * Static Factory for AwsHubRx
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return {@link AwsHubRx}
     *
     */
    public static AwsHubRx getInstance(ContextLogger contextLogger, ModuleContext moduleContext) {
        if (INSTANCE == null) {
            synchronized (AwsHubRx.class) {
                if (INSTANCE == null) {
                    INSTANCE = new AwsHubRx(contextLogger, moduleContext);
                }
            }
        }

        return INSTANCE;
    }

    /**
     * Creates and Returns an Rx-enabled Aws S3Client w/ preconfigured DnpContextRx attributes
     * @param eventHeaders  DnpContextRx EventHeaders {@link EventHeaders}
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) {
        Region region = clientConfig.getRegion();
        String mapKey = region + eventHeaders.dataSpace();

        // Try to reuse client
        if (s3RxClientsByRegion.containsKey(mapKey)) {
            return s3RxClientsByRegion.get(mapKey);
        }

        S3ClientRx s3 = new S3ClientRxImpl(
                eventHeaders.dataSpace(),
                eventHeaders.appName(),
                clientConfig,
                contextLogger);
        s3RxClientsByRegion.put(mapKey, s3);
        return s3;
    }


}
