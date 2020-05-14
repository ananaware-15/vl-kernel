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

    private final AwsClientConfiguration clientConfig;
    private final EventHeaders eventHeaders;
    private final ContextLogger contextLogger;

    private final Map<String, S3ClientRx> s3RxClientsByRegion = Maps.newHashMap();

    /**
     * AwsHub Constructor
     *
     * @param eventHeaders  DnpContext EventHeaders {@link EventHeaders}
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     */
    public AwsHubRx(EventHeaders eventHeaders, ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.eventHeaders = eventHeaders;
        this.contextLogger = contextLogger;
    }

    /**
     * Creates and Returns an Rx-enabled Aws S3Client w/ preconfigured DnpContextRx attributes
     *
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx() {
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
