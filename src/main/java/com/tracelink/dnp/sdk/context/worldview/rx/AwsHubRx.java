package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHubRx {

    private static Map<String, AwsHubRx> hubMap;

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    private final Map<String, S3ClientRx> s3RxClientsByRegion;

    private AwsHubRx(ContextLogger contextLogger, ModuleContext moduleContext) {
        s3RxClientsByRegion = Maps.newHashMap();
        this.contextLogger = contextLogger;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
    }

    /**
     * Static Factory for AwsHubRx.
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHubRx. This is just a control container to manage AWS clients.
     */
    public static AwsHubRx getInstance(ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();

        if (hubMap == null) {
            hubMap = Maps.newConcurrentMap();
        }

        if (!hubMap.containsKey(module)) {
            hubMap.put(module, new AwsHubRx(contextLogger, moduleContext));
        }
        return hubMap.get(module);
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     * @param eventHeaders Event specific context
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) {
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
