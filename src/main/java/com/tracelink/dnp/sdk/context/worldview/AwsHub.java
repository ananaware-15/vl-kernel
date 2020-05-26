package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHub {

    private final AwsClientConfiguration clientConfig;
    private final EventHeaders eventHeaders;
    private final ContextLogger contextLogger;

    private final Map<Region, S3Client> s3ClientsByRegion = Maps.newHashMap();

    /**
     * AwsHub Constructor
     *
     * @param eventHeaders  DnpContext EventHeaders {@link EventHeaders}
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     */
    public AwsHub(EventHeaders eventHeaders, ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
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
