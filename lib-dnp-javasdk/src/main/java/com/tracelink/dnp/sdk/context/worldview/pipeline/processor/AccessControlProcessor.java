package com.tracelink.dnp.sdk.context.worldview.pipeline.processor;

import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.WriteRequestProcessorBase;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.HashMap;
import java.util.Map;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CREATED_BY_AGENT_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CURRENT_STATE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.DATA_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.LAST_UPDATED_BY_AGENT_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROPERTIES_NODE;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SOLUTION_ID;

public class AccessControlProcessor extends WriteRequestProcessorBase {

    @Override
    protected Single<PipelineRequestContextPack> execute(PipelineRequestContextPack contextPack) {
        return Single.fromCallable(() -> {
            for (PipelineRequestContext context : contextPack.getPipelineRequestContextList()) {
                if (context instanceof ExtensiblePipelineContext) {
                    ExtensiblePipelineContext extensibleContext = (ExtensiblePipelineContext) context;
                    JsonObject requestObject = JsonObject.fromJson(extensibleContext.getObjectFromRequest().toString())
                            .get();
                    JsonObject objectFromStore = toJsonObject(extensibleContext.getObjectFromStore());
                    AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(false);
                    AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(false);
                    AtomicBoolean isModifiedByAgent = new AtomicBoolean(false);
                    populateSchemaFlags(extensibleContext.getSchema(), processNetworkIdExistsInSchema,
                            currentStateExistsInSchema, isModifiedByAgent);
                    contextPack.getContextLogger().debug("modified json payload {}", requestObject);
                    Map<String, String> metadata = S3Utils.extractMetadataFromJsonObject(requestObject);
                    if (extensibleContext.getSchema() != null) {
                        metadata = S3Utils.filterPartnerNetworkFieldsFromMetadata(metadata,
                                extensibleContext.getSchema());
                    }
                    metadata = S3Utils.transformMetadata(
                            contextPack.getContextLogger(),
                            metadata,
                            processNetworkIdExistsInSchema,
                            currentStateExistsInSchema,
                            isModifiedByAgent,
                            requestObject,
                            objectFromStore,
                            extensibleContext.isUpdate(),
                            extensibleContext.getObjectId(),
                            extensibleContext.getDnpHeaderData().getOwnerId(),
                            extensibleContext.getDnpHeaderData().getContextualOwner(),
                            extensibleContext.getDnpHeaderData().getProcessNetworkId(),
                            extensibleContext.getWvAccessControls().getTokenClient().getUserId(),
                            extensibleContext.getWvAccessControls().getTokenClient().getAgentId());
                    boolean hasAccess = hasAccess(extensibleContext.getObjectId(), true,
                            metadata, extensibleContext.isUpdate(), extensibleContext);
                    if (!hasAccess) {
                        throw new AccessDeniedException("Access Denied");
                    }
                    validateImmutableFields(extensibleContext, requestObject, objectFromStore);
                    extensibleContext.markProcessorExecuted("AccessControlProcessor");
                }
            }
            contextPack.getContextLogger().debug("Executed extensible processor AccessControlProcessor");
            return contextPack;
        });
    }

    private void validateImmutableFields(ExtensiblePipelineContext context,
                                         JsonObject requestObject,
                                         JsonObject objectFromStore) throws BadRequestException {
        if (context.getAction() != FactGenerator.Action.UPDATE) {
            return;
        }

        // throw an exception if the request has a different PARTNER_NODE_ID
        //fkPartnerNetworkNodeId can't be modified.
        String partnerNodeIdInRequest = requestObject.getJsonObject(DATA_NODE) != null
                ? requestObject.getJsonObject(DATA_NODE).getString(PARTNER_NETWORK_NODE_ID)
                : null;
        String partnerNodeIdInObject = objectFromStore.getJsonObject(DATA_NODE) != null
                ? objectFromStore.getJsonObject(DATA_NODE).getString(PARTNER_NETWORK_NODE_ID)
                : null;
        if ((partnerNodeIdInRequest == null && partnerNodeIdInObject != null)
                || (StringUtils.isNotEmpty(partnerNodeIdInRequest)
                && StringUtils.isNotEmpty(partnerNodeIdInObject)
                && !partnerNodeIdInRequest.equals(partnerNodeIdInObject))) {
            throw new BadRequestException(PARTNER_NETWORK_NODE_ID
                    + " is immutable field and the value of this field has been set"
                    + " and cannot be updated");
        }

        // throw an exception if the request has a different PROCESS_NETWORK_ID
        String processNetworkIdInRequest = requestObject.getString(PROCESS_NETWORK_ID);
        String processNetworkIdInObject = objectFromStore.getString(PROCESS_NETWORK_ID);
        if ((processNetworkIdInRequest == null && processNetworkIdInObject != null)
                || (StringUtils.isNotEmpty(processNetworkIdInRequest)
                && StringUtils.isNotEmpty(processNetworkIdInObject)
                && !processNetworkIdInRequest.equals(processNetworkIdInObject))) {
            throw new BadRequestException(PROCESS_NETWORK_ID
                    + " is immutable field and the value of this field has been set"
                    + " and cannot be updated");
        }
    }

    private JsonObject toJsonObject(com.fasterxml.jackson.databind.JsonNode jsonNode) {
        if (jsonNode == null || jsonNode.isNull() || jsonNode.isEmpty()) {
            return new JsonObject();
        }
        return JsonObject.fromJson(jsonNode.toString()).get();
    }

    private void populateSchemaFlags(Schema schema,
                                     AtomicBoolean processNetworkIdExistsInSchema,
                                     AtomicBoolean currentStateExistsInSchema,
                                     AtomicBoolean isModifiedByAgent) {
        if (schema == null) {
            return;
        }
        if (schema.getDataNode() != null
                && schema.getDataNode().get(PROPERTIES_NODE) != null
                && schema.getDataNode().get(PROPERTIES_NODE).get(PROCESS_NETWORK_ID) != null) {
            processNetworkIdExistsInSchema.set(true);
        }
        if (schema.getDataNode() != null
                && schema.getDataNode().get(PROPERTIES_NODE) != null
                && schema.getDataNode().get(PROPERTIES_NODE).get(CURRENT_STATE) != null) {
            currentStateExistsInSchema.set(true);
        }
        if (schema.getSchemaNode() != null
                && schema.getSchemaNode().get(PROPERTIES_NODE) != null) {
            var schemaPropertiesNode = schema.getSchemaNode().get(PROPERTIES_NODE);
            if (schemaPropertiesNode.get(CREATED_BY_AGENT_ID) != null
                    && schemaPropertiesNode.get(LAST_UPDATED_BY_AGENT_ID) != null) {
                isModifiedByAgent.set(true);
            }
        }
    }

    private boolean hasAccess(String keyRelative, boolean isObjectModeled,
                              Map<String, String> metadata, boolean isUpdate,
                              ExtensiblePipelineContext context) throws Exception {
        metadata = removeSchemaPrefixFromMetadata(metadata);
        return context.getWvAccessControls().hasAccess(keyRelative, convertMetadataForAccessControl(metadata, context),
                context.getDnpHeaderData(), isUpdate, (ClientSchemaManager) context.getSchemaManager(), isObjectModeled,
                context.getSolutionId());
    }

    private Map<String, Object> convertMetadataForAccessControl(Map<String, String> metadata,
                                                                ExtensiblePipelineContext context) {
        Map<String, Object> result = new HashMap<>();
        metadata.keySet().forEach(key -> {
            String camelCaseKey = CaseUtils.snakeCaseToCamelCase(key);
            if (camelCaseKey.equals(SCHEMA_VERSION)) {
                result.put(camelCaseKey, Integer.valueOf(metadata.get(key)));
            } else {
                result.put(camelCaseKey, metadata.get(key));
            }
        });
        result.put(SOLUTION_ID, context.getSolutionId());
        return result;
    }

    private Map<String, String> removeSchemaPrefixFromMetadata(Map<String, String> metadataWithPrefix) {
        Map<String, String> metadata = new HashMap<>();
        for (String key : metadataWithPrefix.keySet()) {
            if (key.startsWith(SCHEMA_PREFIX)) {
                metadata.put(key.substring(SCHEMA_PREFIX.length()), metadataWithPrefix.get(key));
            } else {
                metadata.put(key, metadataWithPrefix.get(key));
            }
        }
        return metadata;
    }
}
