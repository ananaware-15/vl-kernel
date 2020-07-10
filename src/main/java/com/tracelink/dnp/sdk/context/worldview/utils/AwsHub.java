package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;
import software.amazon.awssdk.regions.Region;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class AwsHub {

    private static final Map<String, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    // s3 clients cache (cache size: 100, time to live: 60 minutes, supported clients: [S3Client, S3ClientRx])
    private final AWSClientsCache s3ClientsCache = new AWSClientsCache(100, 60, TimeUnit.MINUTES, Arrays.asList(S3Client.class, S3ClientRx.class));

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
     * Returns S3Client if exists in the clients
     * Creates, stores and returns S3Client w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param eventHeaders eventHeaders
     * @return S3Client instance
     */
    public S3Client getS3Client(EventHeaders eventHeaders) {
        Region region = clientConfig.getRegion();
        String key = String.format("%s::%s::%s", region, eventHeaders.dataSpace(), ReactiveTypeFlag.NON_RX);   // region::dataspace::reactiveType

        S3Client s3Client = null;

        // try to get from cache
        AwsClient s3ClientFromCache = s3ClientsCache.getClient(key);
        if (s3ClientFromCache != null) {
            if (s3ClientFromCache instanceof S3Client) {
                s3Client = (S3Client) s3ClientFromCache;
            } else {
                // found invalid client in cache
                // TODO: handle invalid client, options -
                // 1. Throw exception?
                // 2. Return null?
                // 3. Ignore and treat as if did not find in cache?
            }
        }

        // if not found in cache, create a new one and add it to cache
        if (s3Client == null) {
            s3Client = new S3ClientImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    clientConfig,
                    contextLogger);
            s3ClientsCache.putClient(key, s3Client);
        }

        return s3Client;
    }

    /**
     * Returns S3ClientRx if exists in the clients
     * Creates, stores and returns S3ClientRx w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param eventHeaders eventHeaders
     * @return S3ClientRx instance
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) {
        Region region = clientConfig.getRegion();
        String key = String.format("%s::%s::%s", region, eventHeaders.dataSpace(), ReactiveTypeFlag.RX);   // region::dataspace::reactiveType

        S3ClientRx s3ClientRx = null;

        // try to get from cache
        AwsClient s3ClientRxFromCache = s3ClientsCache.getClient(key);
        if (s3ClientRxFromCache != null) {
            if (s3ClientRxFromCache instanceof S3ClientRx) {
                s3ClientRx = (S3ClientRx) s3ClientRxFromCache;
            } else {
                // found invalid client in cache
                // TODO: handle invalid client, options -
                // 1. Throw exception?
                // 2. Return null?
                // 3. Ignore and treat as if did not find in cache?
            }
        }

        // if not found in cache, create a new one and add it to cache
        if (s3ClientRx == null) {
            s3ClientRx = new S3ClientRxImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    clientConfig,
                    contextLogger);
            s3ClientsCache.putClient(key, s3ClientRx);
        }

        return s3ClientRx;
    }
}
