package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev1.ActionAttributeAuditInfoTypeDef;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev1.MetadataManagerGetModelObjectTreeResponseV1;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreev1.MetadataManagerGetModelObjectTreeV1;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class IdentityCache {

    private static final IdentityCache INSTANCE = new IdentityCache();
    private static final List<String> DUMMY_LOCAL_IDENTITY = List.of("localId");
    private static final long MAX_SIZE = 2000;
    private static final long TIME_TO_LIVE = 30;
    private static final String APP_NAME = "metadata-manager";
    private static final String SMDM_APP_NAME = "secondary-metadata-manager";
    private static final String EVENT_NAME = APP_NAME + ":get-object-model-tree:v1";

    private final Cache<String, List<String>> identityCache;

    private IdentityCache() {
        identityCache = CacheBuilder.newBuilder()
                .maximumSize(MAX_SIZE)
                .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                .recordStats()
                .build();
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via non-RX call) if it is not present in the cache.
     *
     * @param schemaId          - schemaId
     * @param eventClient       - Non-RX Event Client
     * @param logger            - Context logger
     * @return The Solution ID
     */
    public static Single<List<String>> getIdentityAttributes(String schemaId,
                                                             EventClientRx eventClient,
                                                             ContextLogger logger) {

        if (PropertiesUtils.isLocal()) {
            return Single.just(DUMMY_LOCAL_IDENTITY);
        } else {
            return Single.defer(() -> Single.just(INSTANCE.identityCache.getIfPresent(schemaId)))
                    .onErrorResumeNext(ex -> getModelObjectTreeFromMDM(schemaId, eventClient, logger)
                            .doOnSuccess(id -> INSTANCE.identityCache.put(schemaId, id)))
                    .doOnError(ex -> logger.error("Failed to retrieve identity", ex));
        }
    }

    private static Single<List<String>> getModelObjectTreeFromMDM(String schemaId,
                                                               EventClientRx eventClient,
                                                               ContextLogger logger) {

        String appName = EnvironmentUtils.getNamespace().startsWith("olym") ? APP_NAME : SMDM_APP_NAME;

        return Single.defer(() -> Single.just(generateRequest(schemaId, MetadataManagerGetModelObjectTreeV1.ResponseType.SIMPLIFIED)))
                .doOnSuccess(req -> logger.debug("Sending request to {}: {}", appName, req))
                .flatMap(req -> eventClient.send(EVENT_NAME, appName, req,
                        MetadataManagerGetModelObjectTreeResponseV1.class))
                .doOnSuccess(resp -> logger.debug("Received response from {}: {}", appName, resp))
                .map(resp -> parseIdentityAttributes(resp))
                .doOnError(ex -> logger.error("Failed to retrieve Identity", ex));
    }

    static CacheStats getStats() {
        return INSTANCE.identityCache.stats();
    }

    static long getSize() {
        return INSTANCE.identityCache.size();
    }

    static void clear() {
        INSTANCE.identityCache.invalidateAll();
    }

    private static List<String> parseIdentityAttributes(MetadataManagerGetModelObjectTreeResponseV1
                                                                metadataManagerGetModelObjectTreeResponseV1) {
        var attributes = metadataManagerGetModelObjectTreeResponseV1.getAttributes();

        List<String> identityAttributes = new ArrayList<>();
        getIdentityAttributesFromObjectTree(attributes, "", identityAttributes);
        // sort before returning
        Collections.sort(identityAttributes);
        return identityAttributes;
    }

    private static void getIdentityAttributesFromObjectTree(List<ActionAttributeAuditInfoTypeDef> attributes,
                                                            String fieldPrefix,
                                                            List<String> identityAttributes) {
        attributes.stream()
                .forEach(attr -> {
                    if (attr.getTypedef() != null) {
                        getIdentityAttributesFromObjectTree(attr.getTypedef().getAttributes(),
                                attr.getName() + "_",
                                identityAttributes);
                    } else {
                        if (attr.getDisplayIdentity()!= null && attr.getDisplayIdentity()) {
                            identityAttributes.add(fieldPrefix + attr.getName());
                        }
                    }
                });
    }
    
    private static MetadataManagerGetModelObjectTreeV1 generateRequest(
            String schemaId,
            MetadataManagerGetModelObjectTreeV1.ResponseType responseType) {
        return new MetadataManagerGetModelObjectTreeV1().withSchemaId(schemaId).withResponseType(responseType);
    }
}
