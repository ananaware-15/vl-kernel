package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.parser.Json.decodeValue;

public class BaseMemcachedClient extends BaseWorldviewClient {
    protected MemcachedClientDelegate memcachedClientDelegate;

    protected BaseMemcachedClient(ContextLogger contextLogger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  SchemaValidator schemaValidator,
                                  WvAccessControls wvAccessControls,
                                  WorldviewMetricRegistry worldviewMetricRegistry,
                                  RedisClient redisClient,
                                  SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls, worldviewMetricRegistry, redisClient,
                solutionClient);
        this.memcachedClientDelegate = delegate;
    }

    /**
     * Validate access control on set of cached documents
     *
     * @param docs the cached documents, key=id of the doc, value is the doc as a string
     * @return access control validation results
     */
    protected Map<String, Try<Boolean>> validateAccessControls(Map<String, String> docs,
                                                               ReadContext readContext) {
        return docs.entrySet().stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                doc -> {
                    try {
                        if (WorldviewDatabaseUtils.isEnableAccessControl()) {
                            Map<String, Object> docAsMap = Json.decodeValue(doc.getValue(), Map.class).get();
                            String payload = (String) docAsMap.get("payload");
                            var payloadAsMap = (Map<String, Object>) Json.decodeValue(payload, Map.class).get();
                            var accessControlFields = getAccessControlFields(payloadAsMap);
                            var requestAccessControl = prepareRequestAccessControl(doc.getKey(), readContext);
                            validateAccessControl(doc.getKey(), requestAccessControl, accessControlFields);
                        }
                        return Try.of(() -> true);
                    } catch (Throwable t) {
                        return Try.failure(t);
                    }
                }
            ));
    }

    private RequestAccessControl prepareRequestAccessControl(String key, ReadContext readContext) {
        String ownerId = null;
        String processNetworkId = null;
        Optional<String> ownerIdOptional = readContext.getOwnerId();
        if (ownerIdOptional.isPresent()) {
            ownerId = ownerIdOptional.get();
            contextLogger.debug("AccessControl: requestAC-read: ownerId: {}", ownerId);
        }
        Optional<String> processNetworkIdOptional = readContext.getProcessNetworkId();
        if (processNetworkIdOptional.isPresent()) {
            processNetworkId = processNetworkIdOptional.get();
            contextLogger.debug("AccessControl: requestAC-read: processNetworkId: {}", processNetworkId);
        }

        Set<String> processNetworkMemberships = readContext.getProcessNetworkMemberships();
        boolean isLinking = readContext.isLinking();
        Set<String> linkingOff = readContext.getLinkingOff();
        Set<String> requesterMembership = readContext.getRequesterMemberships();
        contextLogger.debug("AccessControl: requestAC-read: processNetworkMemberships: {}, isLinking: {}, "
                        + "linkingOff: {}, requesterMembership: {}",
                processNetworkMemberships, isLinking, linkingOff, requesterMembership);
        return RequestAccessControl.builder(key,
                ownerId, isLinking, linkingOff, false)
                .withAppMembershipNetworkNodeIds(requesterMembership)
                .withProcessNetworkInfo(processNetworkId, readContext.getProcessNetworkMemberships())
                .build();
    }

    /**
     * Validate access controls based on the access control fields from an indexed document
     * These access control fields are used to check the credentials coming from authz token and {@link DnpHeaderData}
     *
     * @param primaryKey primaryKey of the document
     * @param accessControlFields access control fields
     * @throws AccessDeniedException AccessDeniedException
     */
    protected void validateAccessControl(String primaryKey,
                                         RequestAccessControl requestAccessControl,
                                         Map<String, Object> accessControlFields)
            throws Exception {
        if (!wvAccessControls.hasAccess(accessControlFields, requestAccessControl, schemaValidator)) {
            throw new AccessDeniedException("User doesn't have permission for doc:" + primaryKey);
        }
    }

    private Map<String, Object> getAccessControlFields(Map<String, Object> cachedDoc) {
        Map<String, Object> accessControlFields =
                new HashMap<>(Map.of(OWNER_ID, cachedDoc.get(OWNER_ID).toString(),
                        SCHEMA_ID, cachedDoc.get(SCHEMA_ID).toString(),
                        SCHEMA_VERSION, cachedDoc.get(SCHEMA_VERSION)));

        var schemaId = cachedDoc.get(SCHEMA_ID).toString();
        var dataMap = (HashMap<String, String>) (cachedDoc.get("data"));
        if (dataMap.get(PARTNER_NETWORK_NODE_ID) != null) {
            accessControlFields.put(PARTNER_NETWORK_NODE_ID, dataMap.get(PARTNER_NETWORK_NODE_ID));
        }
        if (dataMap.get(PROCESS_NETWORK_ID) != null) {
            accessControlFields.put(PROCESS_NETWORK_ID, dataMap.get(PROCESS_NETWORK_ID));
        }

        return accessControlFields;
    }

    private Schema getSchema(Try<JsonObject> jsonObject) throws Exception {
        if (jsonObject.isFailure()) {
            throw new Exception("Failed to convert string input to json object", jsonObject.getCause());
        }
        if (!jsonObject.get().containsKey(SCHEMA_ID)) {
            throw new NoSuchFieldException("field " + SCHEMA_ID + " not found");
        }
        if (!jsonObject.get().containsKey(SCHEMA_VERSION)) {
            throw new NoSuchFieldException("field " + SCHEMA_VERSION + " not found");
        }
        return schemaValidator.getSchema(jsonObject.get().getString(SCHEMA_ID),
                jsonObject.get().getInteger(SCHEMA_VERSION));
    }

}
