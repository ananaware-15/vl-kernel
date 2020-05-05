package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHub {

    private AwsClientConfiguration clientConfig;
    private EventHeaders eventHeaders;
    private ContextLogger contextLogger;

    private Map<Region, S3Client> s3ClientsByRegion = Maps.newHashMap();

    /**
     * AwsHub Constructor
     *
     * @param eventHeaders  DnpContext EventHeaders {@link EventHeaders}
     * @param contextLogger Shared Logger {@link ContextLogger}
     */
    public AwsHub(EventHeaders eventHeaders, ContextLogger contextLogger) {
        clientConfig = AwsClientConfigRegistry.getConfig(contextLogger);
        this.eventHeaders = eventHeaders;
        this.contextLogger = contextLogger;
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     *
     * @return {@link S3Client}
     */
    public S3Client getS3Client() {
        Region region = clientConfig.getRegion();

        // Try to reuse client
        if (s3ClientsByRegion.containsKey(region)) {
            return s3ClientsByRegion.get(region);
        }

        S3Client s3 = new S3ClientImpl(
                eventHeaders.dataSpace(),
                eventHeaders.appName(),
                clientConfig,
                contextLogger);
        s3ClientsByRegion.put(region, s3);
        return s3;
    }


}
