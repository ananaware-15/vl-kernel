package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.chain.ExtensibleWriteRequestProcessorChain;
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
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;


import java.util.Objects;
import java.util.Optional;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * Shared prepare/process pipeline helpers for SDK-owned extensible clients.
 */
public abstract class BaseExtensibleClient extends BaseWorldviewClient {
    protected final DnpContextRx dnpContextRx;
    protected final CustomPersister persister;

    protected BaseExtensibleClient(
            DnpContextRx dnpContextRx,
            CustomPersister persister,
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            ClientSchemaManager clientSchemaManager,
            WvAccessControls wvAccessControls,
            WorldviewMetricRegistry worldviewMetricRegistry,
            RedisClient redisClient,
            SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient);
        this.dnpContextRx = Objects.requireNonNull(dnpContextRx, "dnpContextRx cannot be null");;
        this.persister = Objects.requireNonNull(persister, "customPersister cannot be null");;
    }

    protected BaseExtensibleClient(
            DnpContextRx dnpContextRx,
            CustomPersister persister,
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
        this.dnpContextRx = Objects.requireNonNull(dnpContextRx, "dnpContextRx cannot be null");;
        this.persister = Objects.requireNonNull(persister, "customPersister cannot be null");;
    }

    protected Single<ExtensiblePipelineContext> preparePipelineContext(
            String fullKey,
            JsonObject objectFromRequest,
            FactGenerator.Action action,
            WriteContext writeContext) {

        String subType;

        JsonNode objectFromRequestJson;
        try {
            objectFromRequestJson = Objects.nonNull(objectFromRequest)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                    : ProcessChainUtils.createEmptyNode();
        } catch (Exception e) {
            return Single.error(new BadRequestException("Failed to parse request json {}", e));
        }

        JsonNode payloadFromRequestJson;
        subType = getSubtypeFromJsonObject(objectFromRequest);

        if (action == FactGenerator.Action.DELETE) {
            payloadFromRequestJson = ProcessChainUtils.createEmptyNode();
        } else {
            if (objectFromRequest == null) {
                return Single.error(new BadRequestException(
                        "ProcessPipelineRequest: Object from request is null for action: " + action));
            }
            payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
        }

        String onBehalfOfApplication = StringUtils.isNotEmpty(contextualOwner) && !contextualOwner.equals(ownerId)
                ? application
                : "";

        ExtensiblePipelineContext context = ExtensiblePipelineContext.extensibleBuilder()
                .setWriteContext(writeContext)
                .setUpdate(action == FactGenerator.Action.UPDATE)
                .setObjectId(fullKey)
                .setOnBehalfOfApplication(onBehalfOfApplication)
                .setObjectFromRequest(objectFromRequestJson)
                .setPayloadFromRequest(payloadFromRequestJson)
                .setAction(action)
                .setReasonForChange("")
                .setSubType(subType)
                .setSolutionId(getSolutionId())
                .setPersister(persister)
                .setSchemaManager(clientSchemaManager)
                .setContextualOwnerId(dnpHeaderData.getContextualOwner())
                .build();

        return Single.just(context);
    }

    protected Single<WriteResult> upsertInternal(String payload, WriteContext writeContext, boolean update)
            throws BadRequestException {
        JsonObject requestObject = JsonObject.fromJson(payload).get();
        String id = requestObject.getString(ID);
        String fullKey = StringUtils.defaultIfBlank(id, "extensible-object");
        String schemaId = getSchemaIdFromJsonObject(requestObject);
        String subType = getSubtypeFromJsonObject(requestObject);
        int schemaVersion = getSchemaVersionFromJsonObject(requestObject);
        AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(false);
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(false);
        AtomicBoolean isModifiedByAgent = new AtomicBoolean(false);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);
        AtomicReference<TLROTSchemaInfoCache.ROTSchemaInfo> rotSchemaInfo =
                new AtomicReference<>(null);
        AtomicReference<ExtensiblePipelineContext> pipelineRequestContext =
                new AtomicReference<>(null);

        FactGenerator.Action action;
        if (update) {
            action = FactGenerator.Action.UPDATE;
        } else {
            action = FactGenerator.Action.CREATE;
        }

        return preparePipelineContext(fullKey, requestObject, action, writeContext)
                .map(prc -> {
                    pipelineRequestContext.set(prc);
                    return prc;
                })
                .flatMap(prc -> getLatestCustomizationFromRedis(getSolutionId(),
                        schemaId, this.eventClientRx, subType).map(customizationFromRedis -> {
                            customizationFromRedis.ifPresent(customization::set);
                            return prc;
                        }))
                .flatMap(prc -> getROTSchemaInfo(getSolutionId(),
                        schemaId, subType, customization.get() != null
                                && customization.get().isPrimaryObjectType(),
                        contextLogger).map(rotSchemaInfoRedis -> {
                            rotSchemaInfoRedis.ifPresent(rotSchemaInfo::set);
                            return prc;
                        }))
                .onErrorResumeNext(e -> {
                    contextLogger.error("Failed to retrieve customizations / ROT from Redis", e);
                    return Single.error(e);
                })
                .map(prc -> {
                    Schema schema = clientSchemaManager.getSchema(schemaId, schemaVersion).isEmpty()
                            ? null : clientSchemaManager.getSchema(schemaId, schemaVersion).get();
                    contextLogger.debug("s3AccessControl: schemaId: {}, schemaVersion: {}", schemaId,
                            schemaVersion);
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                            && schema.getDataNode().get(PROPERTIES_NODE) != null
                            && schema.getDataNode().get(PROPERTIES_NODE).get(PROCESS_NETWORK_ID) != null) {
                        contextLogger.debug("ProcessNetworkId field is found in schema");
                        processNetworkIdExistsInSchema.set(true);
                    }
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                            && schema.getDataNode().get(PROPERTIES_NODE) != null
                            && schema.getDataNode().get(PROPERTIES_NODE).get(CURRENT_STATE) != null) {
                        contextLogger.debug("currentState field is found in schema");
                        currentStateExistsInSchema.set(true);
                    }
                    if (Objects.nonNull(schema) && Objects.nonNull(schema.getSchemaNode())
                            && schema.getSchemaNode().get(PROPERTIES_NODE) != null) {
                        JsonNode schemaPropertiesNode = schema.getSchemaNode().get(PROPERTIES_NODE);
                        if (schemaPropertiesNode.get(CREATED_BY_AGENT_ID) != null
                                && schemaPropertiesNode.get(LAST_UPDATED_BY_AGENT_ID) != null) {
                            contextLogger.debug("createdByAgentId field is found in schema");
                            contextLogger.debug("lastUpdatedByAgentId field is found in schema");
                            isModifiedByAgent.set(true);
                        }
                    }
                    String owningAppName = getOwningAppName(schemaId);
                    String keyToGetSchema = getKeyToFetchSchema(owningAppName, schemaId, subType, getSolutionId());
                    String subtypeName = getSubTypeName(owningAppName, subType);

                    Schema validationSchema = fetchSchema(keyToGetSchema, schemaVersion, subtypeName);

                    prc.setSchema(validationSchema);
                    prc.setIsPrimaryObject(customization.get() != null
                            && customization.get().isPrimaryObjectType());
                    return prc;
                })
                .flatMap(pipelineContext -> {
                    contextLogger.debug("ExtensibleClient is preparing to store payload for key: {}",
                            pipelineContext.getObjectId());
                    contextLogger.debug("ExtensibleClient payload entering pipeline: {}", payload);
                    return processPipelineRequest(pipelineContext);
                })
                .flatMap(contextPack -> {
                    ExtensiblePipelineContext pipelineContext =
                            (ExtensiblePipelineContext) contextPack.getPipelineRequestContextList().get(0);
                    if (pipelineContext.getAction() == FactGenerator.Action.UPDATE) {
                        contextLogger.info("ExtensibleClient update flow completed. "
                                        + "Object is getting stored for key: {}",
                                pipelineContext.getObjectId());
                    } else {
                        contextLogger.info("ExtensibleClient create flow completed. "
                                + "Object is getting stored for key: {}", pipelineContext.getObjectId());
                    }
                    contextLogger.debug("ExtensibleClient persisted payload: {}", payload);
                    return persister.putObject(dnpContextRx, payload, pipelineContext.getWriteContext());
                });
    }

    protected Single<PipelineRequestContextPack> processPipelineRequest(
            ExtensiblePipelineContext pipelineContext) {

        PipelineRequestContextPack pack = ProcessChainUtils.createPipelineRequestContextPack(contextLogger);
        pack.getPipelineRequestContextList().add(pipelineContext);

        ExtensibleWriteRequestProcessorChain extensibleWriteRequestProcessorChain =
                new ExtensibleWriteRequestProcessorChain(contextLogger);
        return extensibleWriteRequestProcessorChain.handle(pack)
                .doOnSuccess(contextPack ->
                        contextLogger.debug("Successfully processed extensible pipeline request for {}",
                                pipelineContext.getObjectId()))
                .doOnError(error -> contextLogger.error(
                        "Failed to process extensible pipeline request for " + pipelineContext.getObjectId(),
                        error));
    }

    protected String getSubtypeFromJsonObject(JsonObject jsonObject) {
        return jsonObject == null ? null : jsonObject.getString(SUBTYPE);
    }

    protected String getSolutionId() {
        return solutionClient.id();
    }

    /**
     * Retrieves ROT schema info based on the provided parameters.
     *
     * @param solutionId the solution ID
     * @param schemaId the schema ID
     * @param subType the subtype
     * @param isPrimaryObjectType flag indicating if the schema is of primary object type
     * @param contextLogger the context logger
     * @return a Single emitting an Optional containing the ROT schema info if found, or empty if not
     */
    protected Single<Optional<TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId, String schemaId, String subType, boolean isPrimaryObjectType,
            ContextLogger contextLogger) {
        contextLogger.debug("getROTSchemaInfo solutionId:{}, schemaId:{}, subType:{}, isPrimaryObjectType:{}",
                solutionId, schemaId, subType, isPrimaryObjectType);
        if (isPrimaryObjectType) {
            return redisClient.init()
                    .flatMap(client -> tlrotSchemaInfoCache.getROTSchemaInfo(
                            solutionId, List.of(Pair.of(schemaId, subType)), client, contextLogger))
                    .map(rotSchemaInfoMap -> rotSchemaInfoMap.values().stream().findFirst())
                    .onErrorResumeNext(throwable -> {
                        contextLogger.error("Error fetching ROT schema info: {}", throwable.getMessage());
                        return Single.error(throwable);
                    });
        } else {
            return Single.just(Optional.empty());
        }
    }

    /**
     * Get schemaId from jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaId
     * @throws BadRequestException if schemaId is not found
     */
    protected String getSchemaIdFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_ID)) {
            throw new BadRequestException("jsonObject or schemaId in jsonObject is null");
        }

        // check if schemaId and is blank
        String schemaId = jsonObject.getString(SCHEMA_ID);
        if (!StringUtils.isBlank(schemaId)) {
            return schemaId;
        } else {
            throw new BadRequestException("schemaId is blank");
        }
    }

    /**
     * Get schemaVersion in jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaVersion
     * @throws BadRequestException if schemaVersion is not found
     */
    protected int getSchemaVersionFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_VERSION)) {
            throw new BadRequestException("jsonObject or schemaVersion in jsonObject is null");
        }

        // check if schemaVersion and is blank
        Integer schemaVersion = MapUtils.getInteger(jsonObject.getMap(), SCHEMA_VERSION);
        if (schemaVersion == null) {
            throw new BadRequestException("schemaVersion is blank");
        }
        return schemaVersion;
    }

    protected String getOwningAppName(String schemaId) {
        if (StringUtils.isNotEmpty(schemaId)) {
            return schemaId.split(":")[0];
        }
        return "";
    }

    protected String getKeyToFetchSchema(String owningAppName,
                                         String schemaId,
                                         String subType,
                                         String solutionId) {
        if (!isEmpty(subType)) {
            String subtypeName = getSubTypeName(owningAppName, subType);
            return solutionId + SchemaUtils.SUBTYPE_KEY_JOINER + subtypeName;
        }
        return schemaId;
    }

    protected String getSubTypeName(String owningAppName, String subType) {
        if (!isEmpty(subType)) {
            return owningAppName + ":" + subType;
        }
        return "";
    }

    protected Schema fetchSchema(String keyToGetSchema, int schemaVersion, String subTypeName) throws Exception {
        clientSchemaManager.setRedisClient(redisClient.init().blockingGet());
        clientSchemaManager.setEventClientRx(eventClientRx);
        contextLogger.debug("BaseExtensible.fetchSchema keyToGetSchema:{}, schemaVersion:{}, subTypeName:{}",
                keyToGetSchema, schemaVersion, subTypeName);

        return isEmpty(subTypeName)
                ? fetchSchemaByVersion(keyToGetSchema, schemaVersion)
                : fetchSchemaWithoutVersion(keyToGetSchema, schemaVersion);
    }

    private Schema fetchSchemaByVersion(String keyToGetSchema, int schemaVersion) throws Exception {
        contextLogger.debug("BaseExtensible.fetchSchemaByVersion keyToGetSchema:{}, schemaVersion:{}",
                keyToGetSchema, schemaVersion);
        return clientSchemaManager
                .getSchema(keyToGetSchema, schemaVersion)
                .orElseThrow(() -> schemaNotFoundException(keyToGetSchema, schemaVersion));
    }

    private Schema fetchSchemaWithoutVersion(String keyToGetSchema, int schemaVersion) throws Exception {
        contextLogger.debug("BaseExtensible.fetchSchemaWithoutVersion keyToGetSchema:{}, schemaVersion:{}",
                keyToGetSchema, schemaVersion);
        Schema schema = clientSchemaManager.getSchema(keyToGetSchema);
        if (schema == null) {
            throw schemaNotFoundException(keyToGetSchema, schemaVersion);
        }
        return schema;
    }

    protected NotFoundException schemaNotFoundException(String schemaId, int schemaVersion) {
        return new NotFoundException(String.format("Schema not found, schemaId:%s, schemaVersion:%d",
                schemaId, schemaVersion));
    }

}
