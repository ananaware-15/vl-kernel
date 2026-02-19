package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.security.RequestAccessControl;
import io.reactivex.Maybe;

import java.util.Set;

public class S3ClientRxCacheAdapterImpl implements S3ClientRxCacheAdapter {
    private final MemcachedClientRx memcachedClient;
    private final Boolean cacheEnabled;
    private final ContextLogger logger;
    private final TLDBCacheMetricRegistry metricRegistry;
    private final WvCacheConfig wvCacheConfig;
    private final CacheInvalidator cacheInvalidator;

    private S3ClientRxCacheAdapterImpl(S3ClientRxCacheAdapterImpl.Builder builder) {
        logger = builder.logger;
        cacheEnabled = builder.cacheEnabled;
        memcachedClient = builder.memcachedClient;
        metricRegistry = builder.metricRegistry;
        wvCacheConfig = builder.wvCacheConfig;
        cacheInvalidator = builder.cacheInvalidator;
    }

    @Override
    public WvCacheConfig getWvCacheConfig() {
        return wvCacheConfig;
    }

    public boolean getGlobalCacheEnabled() {
        return cacheEnabled;
    }

    @Override
    public CacheInvalidator getCacheInvalidator() {
        return cacheInvalidator;
    }

    @Override
    public MemcachedClientRx getMemcachedClient() {
        return memcachedClient;
    }

    @Override
    public Maybe<JsonObject> getWithLoader(String fullKey, S3ObjectLoader loader, ContextLogger logger,
                                           DnpHeaderData headers, Boolean isLinkingOn,
                                           Set<String> linkingOffObjectTypes, Boolean isUpdate,
                                           TLAuthzTokenClient authzTokenClient) {

        var ownerId = headers.getOwnerId();
        var appName = headers.getAppName();
        var processNetworkId = headers.getProcessNetworkId();
        var appMembershipIds = authzTokenClient.getMembershipNetworkNodeId(ownerId, appName);

        RequestAccessControl.Builder requestAccessControlBuilder = RequestAccessControl.builder(
                fullKey, headers.getOwnerId(), isLinkingOn, linkingOffObjectTypes, isUpdate)
                .withAppMembershipNetworkNodeIds(appMembershipIds);

        if (processNetworkId != null) {
            var processNetworkMembershipIds = authzTokenClient
                    .getProcessNetworkMembershipNetworkNodeIds(processNetworkId);
            requestAccessControlBuilder.withProcessNetworkInfo(processNetworkId, processNetworkMembershipIds);
            Set<String> processTeamMemberships = WvUtils.getProcessTeamMembershipsForPN(processNetworkId,
                    authzTokenClient);
            logger.debug("getWithLoader: getProcessTeamMembershipsForPN : {}", processTeamMemberships);
            if (!processTeamMemberships.isEmpty()) {
                requestAccessControlBuilder.withProcessTeamMemberships(processTeamMemberships);
            }
        } else {
            Set<String> processTeamMemberships = WvUtils
                    .getProcessTeamMembershipsForApp(ownerId, appName, authzTokenClient);
            logger.debug("getWithLoader: getProcessTeamMembershipsForApp : {}", processTeamMemberships);
            if (!processTeamMemberships.isEmpty()) {
                requestAccessControlBuilder.withAppMembershipNetworkNodeIds(processTeamMemberships);
            }
        }
        requestAccessControlBuilder.withBaseObjectType(headers.getBaseObjectType());
        requestAccessControlBuilder.withBusinessObject(headers.getBusinessObject());

        return ((MemcachedClientRxImpl) memcachedClient)
                .getWithLoader(Set.of(fullKey), loader, logger, requestAccessControlBuilder)
                .flatMapMaybe(resultMap -> {
                    if (resultMap.get(fullKey) != null) {
                        return Maybe.fromCallable(() -> {
                            JsonObject fromCache = JsonObject.fromJson(resultMap.get(fullKey)).get();
                            if (fromCache.containsKey("payload")) {
                                fromCache = JsonObject.fromJson(fromCache.getString("payload")).get();
                            }
                            JsonObject jsonObject = new JsonObject();
                            fromCache.getMap().forEach((key, value) -> jsonObject.put(
                                    key.startsWith("schema-") ? key.substring("schema-".length()) : key,
                                    value));

                            // add data
                            var data = fromCache.getJsonObject("data");
                            jsonObject.put("data", data);

                            return jsonObject;
                        });
                    } else {
                        return Maybe.empty();
                    }
                });
    }

    public static class Builder {
        private MemcachedClientRx memcachedClient;
        private boolean cacheEnabled;
        private ContextLogger logger;
        private TLDBCacheMetricRegistry metricRegistry;
        private WvCacheConfig wvCacheConfig;
        private CacheInvalidator cacheInvalidator;

        public Builder() {
        }

        public static S3ClientRxCacheAdapterImpl.Builder newInstance() {
            return new S3ClientRxCacheAdapterImpl.Builder();
        }

        public S3ClientRxCacheAdapterImpl.Builder withMemcachedClient(MemcachedClientRx val) {
            memcachedClient = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withWvCachingEnabled(Boolean val) {
            cacheEnabled = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withWvCacheConfig(WvCacheConfig val) {
            wvCacheConfig = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withLogger(ContextLogger val) {
            logger = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withMetricRegistry(TLDBCacheMetricRegistry val) {
            metricRegistry = val;
            return this;
        }

        public S3ClientRxCacheAdapterImpl.Builder withCacheInvalidator(CacheInvalidator val) {
            cacheInvalidator = val;
            return this;
        }

        public S3ClientRxCacheAdapter build() {
            return new S3ClientRxCacheAdapterImpl(this);
        }
    }
}
