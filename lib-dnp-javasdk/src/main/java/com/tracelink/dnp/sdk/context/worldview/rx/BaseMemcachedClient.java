package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

public class BaseMemcachedClient extends BaseWorldviewClient {
    protected MemcachedClientDelegate memcachedClientDelegate;

    protected BaseMemcachedClient(ContextLogger contextLogger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  ClientSchemaManager clientSchemaManager,
                                  WvAccessControls wvAccessControls,
                                  WorldviewMetricRegistry worldviewMetricRegistry,
                                  SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, null, solutionClient);
        this.memcachedClientDelegate = delegate;
    }

    /**
     * Validate access control on set of cached documents
     *
     * @param docs the cached documents, key=id of the doc, value is the doc as a string
     * @return access control validation results
     */
    protected Map<String, Try<Boolean>> validateAccessControls(Map<String, String> docs,
                                                               RequestAccessControl.Builder requestACBuilder,
                                                               Boolean isWrite) {
        return docs.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        doc -> Try.of(() -> {
                            contextLogger.debug("Value for WorldviewDatabaseUtils.isEnableAccessControl: "
                                    + WorldviewDatabaseUtils.isEnableAccessControl());
                            if (WorldviewDatabaseUtils.isEnableAccessControl()) {
                                //In case of s3 cached data, doc value is payload itself.
                                Json.decodeValue(doc.getValue(), TypeReferences.MAP_STRING_OBJECT)
                                        .map(docAsMap ->
                                                Try.success(docAsMap)
                                                        // In case of tldb cached data, doc value is having payload as
                                                        // a part of payload section.
                                                        .map(map -> MapUtils.getString(map, "payload"))
                                                        .filter(StringUtils::isNotEmpty)
                                                        .flatMap(payload -> Json.decodeValue(payload,
                                                                TypeReferences.MAP_STRING_OBJECT))
                                                        .orElse(docAsMap))
                                        .flatMap(payloadAsMap -> Try.run(() -> {
                                            var accessControlFields =
                                                    getAccessControlFields(payloadAsMap);
                                            requestACBuilder.withDataIdentifier(doc.getKey())
                                                    .withSolutionId(getSolutionId());
                                            validateAccessControl(doc.getKey(), requestACBuilder.build(),
                                                    accessControlFields, isWrite);
                                        })).orElseThrow(ex -> ex);
                            }
                            return true;
                        })
                ));
    }

    /**
     * Validate access controls based on the access control fields from an indexed document
     * These access control fields are used to check the credentials coming from authz token and {@link DnpHeaderData}
     *
     * @param primaryKey          primaryKey of the document
     * @param accessControlFields access control fields
     * @throws AccessDeniedException AccessDeniedException
     */
    protected void validateAccessControl(String primaryKey,
                                         RequestAccessControl requestAccessControl,
                                         Map<String, Object> accessControlFields,
                                         Boolean isWrite)
            throws Exception {
        if (!wvAccessControls.hasAccess(accessControlFields, requestAccessControl, clientSchemaManager, isWrite)) {
            throw new AccessDeniedException("User doesn't have permission for doc:" + primaryKey);
        }
    }

    private Map<String, Object> getAccessControlFields(Map<String, Object> cachedDoc) throws JsonProcessingException {
        String ownerId = cachedDoc.get(OWNER_ID).toString();
        String schemaId = cachedDoc.containsKey(SCHEMA_ID)
                ? cachedDoc.get(SCHEMA_ID).toString()
                : cachedDoc.get("schema-" + SCHEMA_ID).toString();
        String schemaVersion = cachedDoc.containsKey(SCHEMA_VERSION)
                ? cachedDoc.get(SCHEMA_VERSION).toString()
                : cachedDoc.get("schema-" + SCHEMA_VERSION).toString();

        Map<String, Object> accessControlFields =
                new HashMap<>(Map.of(OWNER_ID, ownerId, SCHEMA_ID, schemaId, SCHEMA_VERSION, schemaVersion));

        var dataMap = (HashMap<String, String>) (cachedDoc.get("data"));
        if (dataMap.get(PARTNER_NETWORK_NODE_ID) != null) {
            accessControlFields.put(PARTNER_NETWORK_NODE_ID, dataMap.get(PARTNER_NETWORK_NODE_ID));
        }
        if (dataMap.get(PARTNER_NETWORK_NODE_IDS) != null) {
            Object fkPartnerNodeIds = Json.IMPL.getMapper().writeValueAsString(dataMap.get(PARTNER_NETWORK_NODE_IDS));
            accessControlFields.put(PARTNER_NETWORK_NODE_IDS, fkPartnerNodeIds);
        }
        if (dataMap.get(PROCESS_NETWORK_ID) != null) {
            accessControlFields.put(PROCESS_NETWORK_ID, dataMap.get(PROCESS_NETWORK_ID));
        }
        accessControlFields.put(SUBTYPE, cachedDoc.get(SUBTYPE));
        accessControlFields.put(SOLUTION_ID, getSolutionIdWithFallback());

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
        return clientSchemaManager.getSchema(jsonObject.get().getString(SCHEMA_ID),
                jsonObject.get().getInteger(SCHEMA_VERSION)).isEmpty() ? null :
                clientSchemaManager.getSchema(jsonObject.get().getString(SCHEMA_ID),
                jsonObject.get().getInteger(SCHEMA_VERSION)).get();
    }

}
