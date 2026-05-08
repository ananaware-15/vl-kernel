package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.chain.ExtensibleWriteRequestProcessorChain;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.rule.RuleValidatorManager;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Shared prepare/process pipeline helpers for SDK-owned extensible clients.
 */
public abstract class BaseExtensibleClient extends BaseWorldviewClient {

    protected BaseExtensibleClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            ClientSchemaManager clientSchemaManager,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient);
    }

    protected BaseExtensibleClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            ClientSchemaManager clientSchemaManager,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient,
            EventClientRx eventClientRx) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient, eventClientRx);
    }

    protected Single<ExtensiblePipelineContext> preparePipelineContext(
            String fullKey,
            JsonObject objectFromRequest,
            JsonObject objectFromStore,
            FactGenerator.Action action,
            String rawPayload,
            WriteContext writeContext) {

        String schemaId;
        String subType;
        int schemaVersion;
        String subTypeFromStoredObject = null;

        JsonNode objectFromRequestJson;
        JsonNode objectFromStoreJson;
        try {
            objectFromRequestJson = Objects.nonNull(objectFromRequest)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                    : ProcessChainUtils.createEmptyNode();
            objectFromStoreJson = Objects.nonNull(objectFromStore)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromStore)
                    : ProcessChainUtils.createEmptyNode();
        } catch (Exception e) {
            return Single.error(new BadRequestException("Failed to parse request json {}", e));
        }

        JsonNode payloadFromRequestJson;
        JsonNode payloadFromStoreJson;
        subType = getSubtypeFromJsonObject(objectFromRequest);

        if (action == FactGenerator.Action.UPDATE) {
            subTypeFromStoredObject = getSubtypeFromJsonObject(objectFromStore);
            if (!Objects.equals(subType, subTypeFromStoredObject)) {
                return Single.error(new BadRequestException("Invalid subType=\""
                        + subType + "\" for key=" + fullKey + " : must be same as the previous one"));
            }
        }

        if (action == FactGenerator.Action.DELETE) {
            if (objectFromStore == null) {
                return Single.error(new BadRequestException(
                        "ProcessPipelineRequest: Object from store is null for action: " + action));
            }
            try {
                schemaId = getSchemaIdFromJsonObject(objectFromStore);
                schemaVersion = getSchemaVersionFromJsonObject(objectFromStore);
            } catch (BadRequestException e) {
                return Single.error(new BadRequestException(
                        "jsonObject or schemaId/schemaVersion in jsonObject is null"));
            }
            payloadFromRequestJson = ProcessChainUtils.createEmptyNode();
            payloadFromStoreJson = objectFromStoreJson.get(DATA_NODE);
        } else {
            if (action == FactGenerator.Action.UPDATE && objectFromStore == null) {
                return Single.error(new BadRequestException(
                        "ProcessPipelineRequest: Object from store is null for action: " + action));
            }
            if (objectFromRequest == null) {
                return Single.error(new BadRequestException(
                        "ProcessPipelineRequest: Object from request is null for action: " + action));
            }
            try {
                schemaId = getSchemaIdFromJsonObject(objectFromRequest);
                schemaVersion = getSchemaVersionFromJsonObject(objectFromRequest);
            } catch (BadRequestException e) {
                return Single.error(new BadRequestException(
                        "jsonObject or schemaId/schemaVersion in jsonObject is null"));
            }
            subType = getSubtypeFromJsonObject(objectFromRequest);
            payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
            payloadFromStoreJson = objectFromStoreJson.has(DATA_NODE)
                    ? objectFromStoreJson.get(DATA_NODE)
                    : ProcessChainUtils.createEmptyNode();
        }

        boolean isLargeObject = objectFromRequestJson.toString().getBytes(StandardCharsets.UTF_8).length >= 512000;
        String onBehalfOfApplication = StringUtils.isNotEmpty(contextualOwner) && !contextualOwner.equals(ownerId)
                ? application
                : "";

        ExtensiblePipelineContext context = new ExtensiblePipelineContext();
        context.setFullKey(fullKey);
        context.setRawPayload(rawPayload);
        context.setRequestObject(objectFromRequest);
        context.setStoredObject(objectFromStore);
        context.setWriteContext(writeContext);
        context.setUpdate(action == FactGenerator.Action.UPDATE);
        context.setObjectId(fullKey);
        context.setObjectSchemaName(schemaId);
        context.setObjectSchemaVersion(schemaVersion);
        context.setOnBehalfOfApplication(onBehalfOfApplication);
        context.setObjectFromRequest(objectFromRequestJson);
        context.setObjectFromStore(objectFromStoreJson);
        context.setPayloadFromRequest(payloadFromRequestJson);
        context.setPayloadFromStore(payloadFromStoreJson);
        context.setAction(action);
        context.setReasonForChange("");
//        context.setIsLargeObject(isLargeObject);
        context.setSubType(subType);
        context.setSolutionId(getSolutionId());
        context.setSchemaManager(clientSchemaManager);

        return Single.just(context);
    }

    protected Single<WriteResult> upsertInternal(String payload, WriteContext writeContext) {
        return Single.fromCallable(() -> JsonObject.fromJson(payload).get())
                .flatMap(requestObject -> {
                    String schemaId = getSchemaIdFromJsonObject(requestObject);
                    String id = requestObject.getString(ID);
                    String fullKey = schemaId + "#" + id;
                    contextLogger.debug("ExtensibleClient upsertInternal fetching stored object for key: {}", fullKey);

                    // Dummy read path for now. Replace with actual custom-persister read flow later.
                    JsonObject storedObject = null;
                    boolean objectExists = Objects.nonNull(storedObject) && !storedObject.isEmpty();
                    FactGenerator.Action action = objectExists
                            ? FactGenerator.Action.UPDATE
                            : FactGenerator.Action.CREATE;

                    if (objectExists) {
                        contextLogger.info("ExtensibleClient existing object found for key: {}. Update flow will be used.",
                                fullKey);
                    } else {
                        contextLogger.info("ExtensibleClient existing object not found for key: {}. New write flow will be used.",
                                fullKey);
                    }

                    return preparePipelineContext(
                            fullKey,
                            requestObject,
                            storedObject,
                            action,
                            payload,
                            writeContext
                    );
                })
                .flatMap(pipelineContext -> {
                    contextLogger.debug("ExtensibleClient is preparing to store payload for key: {}",
                            pipelineContext.getFullKey());
                    contextLogger.debug("ExtensibleClient payload entering pipeline: {}", payload);
                    return processPipelineRequest(
                            pipelineContext.getFullKey(),
                            pipelineContext.getRequestObject(),
                            pipelineContext.getAction(),
                            null,
                            null,
                            pipelineContext
                    );
                })
                .map(contextPack -> {
                    ExtensiblePipelineContext pipelineContext =
                            (ExtensiblePipelineContext) contextPack.getPipelineRequestContextList().get(0);
                    if (pipelineContext.getAction() == FactGenerator.Action.UPDATE) {
                        contextLogger.info("ExtensibleClient dummy update flow completed. Object is getting stored for key: {}",
                                pipelineContext.getFullKey());
                    } else {
                        contextLogger.info("ExtensibleClient dummy create flow completed. Object is getting stored for key: {}",
                                pipelineContext.getFullKey());
                    }
                    contextLogger.debug("ExtensibleClient dummy persisted payload: {}", payload);
                    return (WriteResult) new ExtensibleWriteResultImpl();
                });
    }

    protected Single<PipelineRequestContextPack> processPipelineRequest(
            String fullKey,
            JsonObject objectFromRequest,
            FactGenerator.Action action,
            TLCustomizationCache.Customization customization,
            TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo,
            ExtensiblePipelineContext pipelineContext) throws Exception {

        JsonNode model;
        JsonNode objectFromRequestJson;
        try {
            objectFromRequestJson = Objects.nonNull(objectFromRequest)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                    : ProcessChainUtils.createEmptyNode();

            String modelInString = customization != null ? customization.getModel() : null;
            model = StringUtils.isBlank(modelInString)
                    ? ProcessChainUtils.createEmptyNode()
                    : ProcessChainUtils.convertToJsonNode(modelInString);
        } catch (Exception ex) {
            contextLogger.error("Error while converting request payload to JsonNode", ex);
            return Single.error(ex);
        }

        if (action != FactGenerator.Action.DELETE) {
            pipelineContext.setPayloadFromRequest(objectFromRequestJson.get(DATA_NODE));
        }

        JsonObject schemaSourceObject = action == FactGenerator.Action.DELETE
                ? pipelineContext.getStoredObject()
                : pipelineContext.getRequestObject();
        if (schemaSourceObject != null) {
            String schemaId = getSchemaIdFromJsonObject(schemaSourceObject);
            int schemaVersion = getSchemaVersionFromJsonObject(schemaSourceObject);
            String subType = getSubtypeFromJsonObject(schemaSourceObject);
            String owningAppName = getOwningAppName(schemaId);
            String keyToGetSchema = getKeyToFetchSchema(owningAppName, schemaId, subType,
                    pipelineContext.getSolutionId());
            String subtypeName = getSubTypeName(owningAppName, subType);
            Schema schema = fetchSchema(keyToGetSchema, schemaVersion, subtypeName);
            pipelineContext.setSchema(schema);
            pipelineContext.setSchemaManager(clientSchemaManager);
        }

        RuleValidatorManager ruleValidatorManager;
        if (rotSchemaInfo != null) {
            ruleValidatorManager = rotSchemaInfo.getFieldRuleValidatorManager();
        } else if (customization != null) {
            ruleValidatorManager = customization.getBusinessRuleValidatorManager();
        } else {
            ruleValidatorManager = null;
        }

        pipelineContext.setCustomization(customization);
        pipelineContext.setRotSchemaInfo(rotSchemaInfo);
        pipelineContext.setDataModel(model);
        pipelineContext.setRuleValidatorManager(ruleValidatorManager);
        pipelineContext.setObjectId(fullKey);
        pipelineContext.setAction(action);
        Map<String, Boolean> attributeMap = generateAttributeMap(model);
        pipelineContext.setAttributeVsDataMeshFlagMap(attributeMap);
        pipelineContext.setIsAudited(ProcessChainUtils.isAudited(model));
        pipelineContext.setSemanticSearchEnabled(ProcessChainUtils.isSemanticSearchEnabled(model));
        pipelineContext.setObjectFromRequest(objectFromRequestJson);

        PipelineRequestContextPack pack = ProcessChainUtils.createPipelineRequestContextPack(contextLogger);
        pack.getPipelineRequestContextList().add(pipelineContext);

        ExtensibleWriteRequestProcessorChain extensibleWriteRequestProcessorChain =
                new ExtensibleWriteRequestProcessorChain(contextLogger);
        return extensibleWriteRequestProcessorChain.handle(pack)
                .doOnSuccess(contextPack ->
                        contextLogger.debug("Successfully processed extensible pipeline request for {}", fullKey))
                .doOnError(error ->
                        contextLogger.error("Failed to process extensible pipeline request for " + fullKey, error));
    }

    protected String getSchemaIdFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_ID)) {
            throw new BadRequestException("jsonObject or schemaId in jsonObject is null");
        }

        String schemaId = jsonObject.getString(SCHEMA_ID);
        if (!StringUtils.isBlank(schemaId)) {
            return schemaId;
        }
        throw new BadRequestException("schemaId is blank");
    }

    protected int getSchemaVersionFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_VERSION)) {
            throw new BadRequestException("jsonObject or schemaVersion in jsonObject is null");
        }

        Integer schemaVersion = MapUtils.getInteger(jsonObject.getMap(), SCHEMA_VERSION);
        if (schemaVersion == null) {
            throw new BadRequestException("schemaVersion is blank");
        }
        return schemaVersion;
    }

    protected String getSubtypeFromJsonObject(JsonObject jsonObject) {
        return jsonObject == null ? null : jsonObject.getString(SUBTYPE);
    }

    protected String getSubTypeName(String owningAppName, String subType) {
        if (StringUtils.isNotEmpty(subType)) {
            return owningAppName + ":" + subType;
        }
        return "";
    }

    protected String getKeyToFetchSchema(String owningAppName,
                                         String schemaId,
                                         String subType,
                                         String solutionId) {
        if (StringUtils.isNotEmpty(subType)) {
            return solutionId + SchemaUtils.SUBTYPE_KEY_JOINER + getSubTypeName(owningAppName, subType);
        }
        return schemaId;
    }

    protected String getOwningAppName(String schemaId) {
        if (StringUtils.isNotEmpty(schemaId)) {
            return schemaId.split(":")[0];
        }
        return "";
    }

    protected Schema fetchSchema(String keyToGetSchema, int schemaVersion, String subTypeName) throws Exception {
        clientSchemaManager.setRedisClient(redisClient.init().blockingGet());
        clientSchemaManager.setEventClientRx(eventClientRx);
        return StringUtils.isEmpty(subTypeName)
                ? clientSchemaManager.getSchema(keyToGetSchema, schemaVersion)
                .orElseThrow(() -> schemaNotFoundException(keyToGetSchema, schemaVersion))
                : getSchemaWithoutVersion(keyToGetSchema, schemaVersion);
    }

    protected NotFoundException schemaNotFoundException(String schemaId, int schemaVersion) {
        return new NotFoundException(String.format("Schema not found, schemaId:%s, schemaVersion:%d",
                schemaId, schemaVersion));
    }

    protected String getSolutionId() {
        return solutionClient.id();
    }

    protected Map<String, Boolean> generateAttributeMap(JsonNode model) {
        return new HashMap<>();
    }

    private Schema getSchemaWithoutVersion(String keyToGetSchema, int schemaVersion) throws Exception {
        Schema schema = clientSchemaManager.getSchema(keyToGetSchema);
        if (schema == null) {
            throw schemaNotFoundException(keyToGetSchema, schemaVersion);
        }
        return schema;
    }
}
