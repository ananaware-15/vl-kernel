package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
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
    private final EventHeaders eventHeaders;

    private final Map<String, S3ClientRx> s3RxClientsByRegion;

    private AwsHubRx(EventHeaders eventHeaders, ContextLogger contextLogger, ModuleContext moduleContext) {
        s3RxClientsByRegion = Maps.newHashMap();
        this.contextLogger = contextLogger;
        this.eventHeaders = eventHeaders;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
    }

    /**
     * Static Factory for AwsHubRx.
     * @param eventHeaders  DnpContext EventHeaders {@link EventHeaders}
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHubRx. This is just a control container to manage AWS clients.
     */
    public static AwsHubRx getInstance(
            EventHeaders eventHeaders, ContextLogger contextLogger, ModuleContext moduleContext) {
        if (INSTANCE == null) {
            synchronized (AwsHubRx.class) {
                if (INSTANCE == null) {
                    INSTANCE = new AwsHubRx(eventHeaders, contextLogger, moduleContext);
                }
            }
        }
        return INSTANCE;
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     *
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx() {
        Region region = clientConfig.getRegion();
        String mapKey = region + eventHeaders.dataSpace();

        contextLogger.info(String.valueOf(s3RxClientsByRegion.values()));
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
