package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.S3ClientsCache;
import com.tracelink.dnp.sdk.exceptions.InvalidAwsClientException;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class AwsHub {

    private static final Map<String, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;

    // s3 clients
    private static final S3ClientsCache s3ClientsCache = S3ClientsCache.getInstance();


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
     * Creates, stores and returns S3Client w/ preconfigured DnpContext attributes if it does not exists in the clients
     *
     * @param eventHeaders eventHeaders
     * @return S3Client instance
     */
    public S3Client getS3Client(EventHeaders eventHeaders) throws InvalidAwsClientException {
        Region region = clientConfig.getRegion();
        String key = region + eventHeaders.dataSpace();

        S3Client s3Client = (S3Client) s3ClientsCache.getClient(S3ClientsCache.ClientType.S3, key);

        if (s3Client == null) {
            s3Client = new S3ClientImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    clientConfig,
                    contextLogger);
            s3ClientsCache.putClient(S3ClientsCache.ClientType.S3, key, s3Client);
        }

        return (S3Client) s3ClientsCache.getClient(S3ClientsCache.ClientType.S3, key);
    }

    /**
     * Returns S3ClientRx if exists in the clients
     * Creates, stores and returns S3ClientRx w/ preconfigured DnpContext attributes if it does not exists in the clients
     *
     * @param eventHeaders eventHeaders
     * @return S3ClientRx instance
     */
    public S3ClientRx getS3RxClient(EventHeaders eventHeaders) throws InvalidAwsClientException {
        Region region = clientConfig.getRegion();
        String key = region + eventHeaders.dataSpace();

        S3ClientRx s3RxClient = (S3ClientRx) s3ClientsCache.getClient(S3ClientsCache.ClientType.S3_RX, key);

        if (s3RxClient == null) {
            s3RxClient = new S3ClientRxImpl(
                    eventHeaders.dataSpace(),
                    eventHeaders.appName(),
                    clientConfig,
                    contextLogger);
            s3ClientsCache.putClient(S3ClientsCache.ClientType.S3_RX, key, s3RxClient);
        }

        return (S3ClientRx) s3ClientsCache.getClient(S3ClientsCache.ClientType.S3_RX, key);
    }
}
