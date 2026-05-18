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
                .build();

        return Single.just(context);
    }

    protected Single<WriteResult> upsertInternal(String payload, WriteContext writeContext) {
        return Single.fromCallable(() -> JsonObject.fromJson(payload).get())
                .flatMap(requestObject -> {
                    String id = requestObject.getString(ID);
                    String fullKey = StringUtils.defaultIfBlank(id, "extensible-object");
                    contextLogger.debug("ExtensibleClient upsertInternal fetching stored object for key: {}", fullKey);

                    // read path for now. Replace with actual custom-persister read flow later.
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
}
