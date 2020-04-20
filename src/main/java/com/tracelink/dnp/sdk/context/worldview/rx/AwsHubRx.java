package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHubRx {

    private AwsClientConfiguration clientConfig;
    private EventHeaders eventHeaders;
    private ContextLogger contextLogger;

    private Map<Region, S3ClientRx> s3RxClientsByRegion = Maps.newHashMap();

    /**
     * AwsHub Constructor
     *
     * @param eventHeaders  DnpContext EventHeaders {@link EventHeaders}
     * @param contextLogger Shared Logger {@link ContextLogger}
     */
    public AwsHubRx(EventHeaders eventHeaders, ContextLogger contextLogger) {
        clientConfig = AwsClientConfigRegistry.getConfig(contextLogger);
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

        // Try to reuse client
        if (s3RxClientsByRegion.containsKey(region)) {
            return s3RxClientsByRegion.get(region);
        }

        S3ClientRx s3 = new S3ClientRxImpl(
                eventHeaders.dataSpace(),
                eventHeaders.appName(),
                clientConfig,
                contextLogger);
        s3RxClientsByRegion.put(region, s3);
        return s3;
    }


}
