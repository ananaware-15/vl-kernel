package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.parser.Json.decodeValue;

public class BaseMemcachedClient extends BaseWorldviewClient {
    protected MemcachedClientDelegate memcachedClientDelegate;

    protected BaseMemcachedClient(ContextLogger contextLogger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  SchemaValidator schemaValidator,
                                  WvAccessControls wvAccessControls,
                                  WorldviewMetricRegistry worldviewMetricRegistry) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls, worldviewMetricRegistry);
        this.memcachedClientDelegate = delegate;
    }

    /**
     * Validate access control on set of cached documents
     *
     * @param docs the cached documents, key=id of the doc, value is the doc as a string
     * @return access control validation results
     */
    protected Map<String, Try<Boolean>> validateAccessControls(Map<String, String> docs, DataLoader dataLoader) {
        return docs.entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        doc -> {
                            try {
                                if (dataLoader.isAccessControlsEnabled()) {
                                    final boolean wvAccessControlsIsAcDisabled =
                                            wvAccessControls.isAccessControlsDisabled();
                                    // setting the isAccessControlsDisabled in WvAccessControls based on the data loader
                                    wvAccessControls.setAccessControlsDisabled(!dataLoader.isAccessControlsEnabled());
                                    Map<String, Object> docAsMap = Json.decodeValue(doc.getValue(), Map.class).get();
                                    Map<String, Object> accessControlFields = new HashMap<>();
                                    // in case of S3, the access control fields will not be under "payload" attribute
                                    if (dataLoader instanceof S3ObjectLoader) {
                                        accessControlFields = getAccessControlFields(docAsMap);
                                    } else {
                                        String payload = (String) docAsMap.get("payload");
                                        var payloadAsMap = (Map<String, Object>) Json.decodeValue(payload, Map.class)
                                                .get();
                                        accessControlFields = getAccessControlFields(payloadAsMap);
                                    }
                                    validateAccessControl(doc.getKey(), accessControlFields);
                                    // setting the isAccessControlsDisabled in WvAccessControls to its original value
                                    wvAccessControls.setAccessControlsDisabled(wvAccessControlsIsAcDisabled);
                                }
                                return Try.of(() -> true);
                            } catch (Throwable t) {
                                return Try.failure(t);
                            }
                        }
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
    protected void validateAccessControl(String primaryKey, Map<String, Object> accessControlFields)
            throws Exception {
        if (!wvAccessControls.hasAccess(primaryKey, accessControlFields, dnpHeaderData, false, schemaValidator)) {
            throw new AccessDeniedException("User doesn't have permission for doc:" + primaryKey);
        }
    }


    private Map<String, Object> getAccessControlFields(Map<String, Object> cachedDoc) {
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
