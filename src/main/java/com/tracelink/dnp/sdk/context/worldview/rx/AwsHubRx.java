package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;

public class AwsHubRx {

    private static final Map<String, AwsHubRx> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private static final Map<String, S3ClientRx> S3CLIENT_MAP = Maps.newConcurrentMap();

    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;
    private final Vertx vertx;

    private AwsHubRx(ContextLogger contextLogger, ModuleContext moduleContext, Vertx vertx) {
        this.contextLogger = contextLogger;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.vertx = vertx;
    }

    /**
     * Static Factory for AwsHubRx.
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @param vertx vertx instance
     * @return AwsHubRx. This is just a control container to manage AWS clients.
     */
    public static AwsHubRx getInstance(Vertx vertx, ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();

        if (!CONCURRENT_HUBMAP.containsKey(module)) {
            CONCURRENT_HUBMAP.put(module, new AwsHubRx(contextLogger, moduleContext, vertx));
        }
        return CONCURRENT_HUBMAP.get(module);
    }

    /**
     * Creates and Returns an Rx-enabled Aws S3Client w/ preconfigured DnpContextRx attributes
     * @param eventHeaders the event header containing dataspace and appName.
     *
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) {
        return getS3ClientRxByDataSpaceAndAppName(eventHeaders.dataSpace(), eventHeaders.appName());
    }

    /**
     * Creates and Returns an Rx-enabled Aws S3Client w/ preconfigured DnpContextRx attributes
     * @param dnpMessageHeaderInternal the dnp message internal containing dataspace and appName.
     *
     * @return {@link S3ClientRx}
     */
    public S3ClientRx getS3ClientRx(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        return getS3ClientRxByDataSpaceAndAppName(dnpMessageHeaderInternal.getDataSpace(),
                MPF_SYSTEM_NAME);
    }

    /**
     * Creates and Returns an Aws S3Client w/ preconfigured DnpContext attributes
     * @param dataspace the dataspace
     * @param appName the app name
     * @return {@link S3ClientRx}
     */
    private S3ClientRx getS3ClientRxByDataSpaceAndAppName(String dataspace, String appName) {
        Region region = clientConfig.getRegion();
        String mapKey = String.format("%s:%s:%s", region, dataspace, appName);

        if (!S3CLIENT_MAP.containsKey(mapKey)) {
            S3ClientRx s3 = new S3ClientRxImpl(
                    vertx,
                    dataspace,
                    appName,
                    clientConfig,
                    contextLogger);
            S3CLIENT_MAP.put(mapKey, s3);
        }
        return S3CLIENT_MAP.get(mapKey);
    }

}
