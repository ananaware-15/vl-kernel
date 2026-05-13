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
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.chain.ExtensibleWriteRequestProcessorChain;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Shared prepare/process pipeline helpers for SDK-owned extensible clients.
 */
public abstract class BaseExtensibleClient extends BaseWorldviewClient {
    protected DnpContextRx dnpContextRx;
    protected CustomPersister persister;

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
            WriteContext writeContext) {

        String subType;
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
            // Schema-backed validation is disabled for the dummy extensible flow for now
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
            // Schema-backed validation is disabled for the dummy extensible flow for now
            subType = getSubtypeFromJsonObject(objectFromRequest);
            payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
            payloadFromStoreJson = objectFromStoreJson.has(DATA_NODE)
                    ? objectFromStoreJson.get(DATA_NODE)
                    : ProcessChainUtils.createEmptyNode();
        }

        String onBehalfOfApplication = StringUtils.isNotEmpty(contextualOwner) && !contextualOwner.equals(ownerId)
                ? application
                : "";

        ExtensiblePipelineContext context = new ExtensiblePipelineContext();
        context.setWriteContext(writeContext);
        context.setUpdate(action == FactGenerator.Action.UPDATE);
        context.setObjectId(fullKey);
        context.setOnBehalfOfApplication(onBehalfOfApplication);
        context.setObjectFromRequest(objectFromRequestJson);
        context.setObjectFromStore(objectFromStoreJson);
        context.setPayloadFromRequest(payloadFromRequestJson);
        context.setPayloadFromStore(payloadFromStoreJson);
        context.setAction(action);
        context.setReasonForChange("");
        context.setSubType(subType);
        context.setSolutionId(getSolutionId());
        context.setSchemaManager(clientSchemaManager);

        return Single.just(context);
    }

    protected Single<WriteResult> upsertInternal(String payload, WriteContext writeContext) {
        return Single.fromCallable(() -> JsonObject.fromJson(payload).get())
                .flatMap(requestObject -> {
                    String id = requestObject.getString(ID);
                    String fullKey = StringUtils.defaultIfBlank(id, "extensible-object");
                    contextLogger.debug("ExtensibleClient upsertInternal fetching stored object for key: {}", fullKey);

                    // Dummy read path for now. Replace with actual custom-persister read flow later.
                    JsonObject storedObject = null;
                    boolean objectExists = Objects.nonNull(storedObject) && !storedObject.isEmpty();
                    FactGenerator.Action action = objectExists
                            ? FactGenerator.Action.UPDATE
                            : FactGenerator.Action.CREATE;

                    if (objectExists) {
                        contextLogger.info("ExtensibleClient existing object found for key: {}."
                                        + " Update flow will be used.", fullKey);
                    } else {
                        contextLogger.info("ExtensibleClient existing object not found for key: {}. "
                                        + "New write flow will be used.", fullKey);
                    }

                    return preparePipelineContext(
                            fullKey,
                            requestObject,
                            storedObject,
                            action,
                            writeContext
                    );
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
                        contextLogger.info("ExtensibleClient dummy update flow completed. "
                                        + "Object is getting stored for key: {}",
                                pipelineContext.getObjectId());
                    } else {
                        contextLogger.info("ExtensibleClient dummy create flow completed. "
                                        + "Object is getting stored for key: {}", pipelineContext.getObjectId());
                    }
                    contextLogger.debug("ExtensibleClient dummy persisted payload: {}", payload);
                    return persister.putObject(dnpContextRx, payload, pipelineContext.getWriteContext());
                });
    }

    protected Single<PipelineRequestContextPack> processPipelineRequest(
            ExtensiblePipelineContext pipelineContext) {
        JsonNode model = ProcessChainUtils.createEmptyNode();
        FactGenerator.Action action = pipelineContext.getAction();
        if (action != FactGenerator.Action.DELETE) {
            pipelineContext.setPayloadFromRequest(pipelineContext.getObjectFromRequest().get(DATA_NODE));
        }

        pipelineContext.setDataModel(model);
        pipelineContext.setRuleValidatorManager(null);
        pipelineContext.setAction(action);
        Map<String, Boolean> attributeMap = generateAttributeMap(model);
        pipelineContext.setAttributeVsDataMeshFlagMap(attributeMap);
        pipelineContext.setIsAudited(ProcessChainUtils.isAudited(model));
        pipelineContext.setSemanticSearchEnabled(ProcessChainUtils.isSemanticSearchEnabled(model));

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

    protected Map<String, Boolean> generateAttributeMap(JsonNode model) {
        return new HashMap<>();
    }
}
