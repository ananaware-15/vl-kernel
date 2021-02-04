package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.js.tldb.TLDBWriteBatch;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.common.util.DbUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.schema.SchemaRegistryInfo;
import io.reactivex.Single;
import org.apache.commons.collections4.map.HashedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Base for shared functionalities for tldb client delegators.
 */
public abstract class TLDBClientBase {

    protected abstract ContextLogger getContextLogger();

    protected abstract String getUserId();

    protected abstract String getOwnerId();

    protected abstract String getProcessNetworkId();

    protected abstract String getAppName();

    protected abstract Set<String> getRequesterMemberships();

    protected abstract boolean isLinking();

    protected abstract Set<String> getLinkingOff();

    protected TLCustomizationCache tlCustomizationCache;
    protected WriteRequestProcessorChain writeRequestProcessorChain;
    protected TLDBMetricRegistry tldbMetricRegistry;

    protected TLDBDelegator.WriteContextPack packContext(WriteContext writeContext) {
        return new TLDBDelegator.WriteContextPack()
                .setWriteContext(writeContext)
                .setContextLogger(getContextLogger())
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff());
    }

    protected TLDBDelegator.ReadContextPack packContext(ReadContext readContext) {
        return new TLDBDelegator.ReadContextPack()
                .setReadContext(readContext)
                .setContextLogger(getContextLogger())
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff());
    }


    protected Single<Map<FactGenerator.Action, List<String>>> getDataMapWithActonType(FactGenerator.Action type,
                                                                                      List<String> jsons) {


        Map<FactGenerator.Action, List<String>> dataMap = new HashedMap<>();
        return Single.just(dataMap)
                .map(m -> {
                    m.put(type, jsons);
                    return dataMap;
                });
    }

    /**
     * Non-Rx implementation
     * This function will do the following:
     * 1. prepare PipelineRequestContext based on each request data
     * 2. get saved data from TLDB and set to PipelineRequestContext if needed
     * 3. get customization from MDM and set to PipelineRequestContext
     * 4. use PipelineRequestContext to do business rule validation and fact message generation
     *    through writeRequestProcessorChain
     * 5. publish fact message
     * 6. mark metrics
     * @param dataMap - data map with Action type as key, and list of json data as value
     * @param solutionId - solutionId
     * @param packContext - WriteContextPack
     * @param dnpContext - dnpContext
     * @param dbRx - TLDBDelegator
     * @return - pipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> requestProcessorChain(Map<FactGenerator.Action, List<String>> dataMap,
                                                                       String solutionId,
                                                                       TLDBDelegator.WriteContextPack packContext,
                                                                       DnpContext dnpContext,
                                                                       TLDBDelegator dbRx) {

        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx))
                .flatMap(ctx -> getAndProcessCustomization(solutionId, contextMap, packContext, ctx,
                        dnpContext.transport().events(), dbRx))
                .flatMap(ctx -> handleCustomizationThroughProcessorChain(contextLogger, ctx))
                .flatMap(ctx -> publishFactMessage(ctx, dnpContext.transport().messages()))
                .map(ctx -> {
                    markPassToMetric(dataMap);
                    return ctx;
                })
                .onErrorResumeNext(e -> {
                    markFailureToMetric(dataMap);
                    return handleProcessorChainException(e);
                });

    }

    /**
     * Rx implementation
     * This function will do the following:
     * 1. prepare PipelineRequestContext based on each request data
     * 2. get saved data from TLDB and set to PipelineRequestContext if needed
     * 3. get customization from MDM and set to PipelineRequestContext
     * 4. use PipelineRequestContext to do business rule validation and fact message generation
     *    through writeRequestProcessorChain
     * 5. publish fact message
     * 6. mark metrics
     * @param dataMap - data map with Action type as key, and list of json data as value
     * @param solutionId - solutionId
     * @param packContext - WriteContextPack
     * @param dnpContextRx - dnpContextRx
     * @param dbRx - TLDBDelegator
     * @return - pipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> requestProcessorChain(Map<FactGenerator.Action, List<String>> dataMap,
                                                                       String solutionId,
                                                                       TLDBDelegator.WriteContextPack packContext,
                                                                       DnpContextRx dnpContextRx,
                                                                       TLDBDelegator dbRx) {

        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx))
                .flatMap(ctx -> getAndProcessCustomization(solutionId, contextMap, packContext, ctx,
                        dnpContextRx.transport().events(), dbRx))
                .flatMap(ctx -> handleCustomizationThroughProcessorChain(contextLogger, ctx))
                .flatMap(ctx -> publishFactMessage(ctx, dnpContextRx.transport().messages()))
                .map(ctx -> {
                    markPassToMetric(dataMap);
                    return ctx;
                })
                .onErrorResumeNext(e -> {
                    markFailureToMetric(dataMap);
                    return handleProcessorChainException(e);
                });
    }

    protected Single<PipelineRequestContextPack> prepareToGetCustomization(
            Map<FactGenerator.Action, List<String>> map,
            Map<String, List<PipelineRequestContext>> contextMap,
            Map<String, PipelineRequestContext> primaryKeyMap,
            TLDBDelegator.WriteContextPack packContext) {

        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();

        PipelineRequestContextPack pipelineRequestContextPack =
                ProcessChainUtils.createPipelineRequestContextPack(contextLogger);

        contextLogger.debug("TLDBDelegator InsertProcessor: there are {} typeof  requests to process.", map.size());
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PREPARE_TO_GET_CUSTOMIZATION_TIME)
                .get()
                .record(() -> Single.just(map)
                        .flatMap(jsonMap -> {
                            for (FactGenerator.Action type : jsonMap.keySet()) {
                                if (type.equals(FactGenerator.Action.CREATE)) {
                                    processCreateRequest(jsonMap.get(type), contextLogger, contextMap);
                                } else if (type.equals(FactGenerator.Action.UPDATE)) {
                                    processUpdateRequest(jsonMap.get(type), contextLogger, contextMap,
                                            primaryKeyMap);
                                } else if (type.equals(FactGenerator.Action.DELETE)) {
                                    processDeleteRequest(jsonMap.get(type), contextLogger, contextMap,
                                            primaryKeyMap);
                                } else {
                                    throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                                            "ProcessorChain: unsupported operation.");
                                }
                            }
                            contextLogger.debug("ProcessorChain: there are {} schemaIds in contextMap"
                                            + ", and {} primaryKeys in primaryKeyMap.", contextMap.size(),
                                    primaryKeyMap.size());
                            return Single.just(pipelineRequestContextPack);
                        })
                );
    }

    protected void processCreateRequest(List<String> jsons,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap) throws Exception {

        List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(jsons);
        for (JsonNode jsonNode : jsonNodes) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_REQUEST).get().increment();
            // get payload node for delta calculation
            JsonNode payloadNode = ProcessChainUtils.getDataNode(jsonNode);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            pipelineRequestContext.setPayloadFromRequest(payloadNode);
            // no data from store since it is a create request
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setAction(FactGenerator.Action.CREATE);
            String schemaId = ProcessChainUtils.extractSchemaId(jsonNode).get();
            if (schemaId == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schemaId is missing from data.");
            }
            contextLogger.debug("ProcessorChain InsertProcessor: extracted schemaId: {} from "
                    + "payload.", schemaId);
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
        }
    }

    protected void processUpdateRequest(List<String> jsons,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap,
                                        Map<String, PipelineRequestContext> primaryKeyMap) throws Exception {

        List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(jsons);
        for (JsonNode jsonNode : jsonNodes) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_UPDATE_REQUEST).get().increment();
            JsonNode payloadNode = ProcessChainUtils.getDataNode(jsonNode);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            // setup empty node for now
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setPayloadFromRequest(payloadNode);
            pipelineRequestContext.setAction(FactGenerator.Action.UPDATE);
            String schemaId = ProcessChainUtils.extractSchemaId(jsonNode).get();
            if (schemaId == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schemaId is missing from data.");
            }
            contextLogger.debug("ProcessorChain UpdateProcessor: extracted schemaId: {} from payload.",
                    schemaId);
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
            Try<String> idTry = ProcessChainUtils.extractId(jsonNode);
            // if id present, then we get primaryKey, and put it into map
            if (idTry.isSuccess()) {
                String primaryKey = DbUtils.generatePrimaryKey(schemaId, idTry.get());
                contextLogger.debug("ProcessorChain UpdateProcessor: generated primaryKey: {} "
                        + "for payload.", primaryKey);
                primaryKeyMap.put(primaryKey, pipelineRequestContext);
            }
        }
    }

    protected void processDeleteRequest(List<String> keys,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap,
                                        Map<String, PipelineRequestContext> primaryKeyMap) {

        for (String key : keys) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_DELETE_REQUEST).get().increment();
            // get schemaId from primaryKey
            String schemaId = key.split("#")[0];
            contextLogger.debug("TLDBDelegator DeleteProcessor: extracted schemaId: {} from payload.",
                    schemaId);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            // set empty node for now
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setPayloadFromRequest(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setAction(FactGenerator.Action.DELETE);
            // setup map for relationship primaryKey -> context
            primaryKeyMap.put(key, pipelineRequestContext);
            // setup map for relationship schemaId -> list of context
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
        }
    }

    protected Single<PipelineRequestContextPack> getStoredDataFromDB(
            ContextLogger contextLogger,
            Map<String, PipelineRequestContext> primaryKeyMap,
            PipelineRequestContextPack pipelineRequestContextPack,
            TLDBDelegator dbRx) {

        TLDBDelegator.ReadContextPack readContextPack = genNewReadContextPack();
        contextLogger.debug("TLDBDelegator getStoredDataProcessor: there are {} keys to find from TLDB.",
                primaryKeyMap.size());

        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_STORED_DATA_FROM_DB_TIME)
                .get()
                .record(() -> {
                    // only when there are update and delete requests, need to get data from TLDB
                    if (primaryKeyMap.size() != 0) {
                        return dbRx.getMany(new ArrayList<>(primaryKeyMap.keySet()), readContextPack)
                                .map(ReadResult::documents)
                                .flatMap(entryList -> {
                                    contextLogger.debug("TLDBDelegator getStoredDataProcessor: received {} "
                                            + "records from TLDB.", entryList.size());
                                    for (ReadResultEntry readResultEntry : entryList) {
                                        String primaryKey = readResultEntry.primaryKey().get();
                                        Optional<String> payload = readResultEntry.payload();
                                        contextLogger.debug("TLDBDelegator getStoredDataProcessor: received "
                                                + "record's primaryKey: {}.", primaryKey);
                                        if (payload.isPresent()) {
                                            contextLogger.debug("TLDBDelegator getStoredDataProcessor: received "
                                                            + "record's payload: {}.", payload.get());
                                            // convert json to jsonNode
                                            JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(payload.get());
                                            // get data section
                                            JsonNode dataNode = ProcessChainUtils.getDataNode(jsonNode);
                                            // put json node to context
                                            primaryKeyMap.get(primaryKey).setPayloadFromStore(dataNode);
                                        }
                                    }
                                    return Single.just(pipelineRequestContextPack);
                                });
                    }
                    return Single.just(pipelineRequestContextPack);
                });
    }

    protected Single<PipelineRequestContextPack> publishFactMessage(
            PipelineRequestContextPack pipelineRequestContextPack,
            MessageClient messageClient) {
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PUBLISH_FACT_MESSAGE_TIME).get()
                .record(() -> Single.just(pipelineRequestContextPack)
                        .flatMap(pack -> {
                            for (PipelineRequestContext context : pack.getPipelineRequestContextList()) {
                                messageClient.publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE,
                                        context.getDataMeshFactMessage());
                            }
                            return Single.just(pack);
                        }));
    }

    protected Single<PipelineRequestContextPack> publishFactMessage(
            PipelineRequestContextPack pipelineRequestContextPack,
            MessageClientRx messageClientRx) {
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PUBLISH_FACT_MESSAGE_TIME).get()
                .record(() -> Single.just(pipelineRequestContextPack)
                        .flatMap(pack -> {
                            for (PipelineRequestContext context : pack.getPipelineRequestContextList()) {
                                messageClientRx.publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE,
                                        context.getDataMeshFactMessage());
                            }
                            return Single.just(pack);
                        }));
    }

    protected Single<PipelineRequestContextPack> handleCustomizationThroughProcessorChain(
            ContextLogger logger,
            PipelineRequestContextPack contextPack) {

        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum
                .TOTAL_HANDLE_CUSTOMIZATION_THROUGH_PROCESSOR_CHAIN_TIME)
                .get()
                .record(() -> Single.just(contextPack)
                        .flatMap(p -> {
                            int size = contextPack.getPipelineRequestContextList().size();
                            logger.debug("TLDBDelegator CustomizationProcessor: there are {} requests to process.",
                                    size);
                            if (size != 0) {
                                return writeRequestProcessorChain.handle(p);
                            }
                            return Single.just(p);
                        }));
    }

    protected Single<PipelineRequestContextPack> getAndProcessCustomization(
            String solutionId,
            Map<String, List<PipelineRequestContext>> contextMap,
            TLDBDelegator.WriteContextPack packContext,
            PipelineRequestContextPack pipelineRequestContextPack,
            EventClient eventClient,
            TLDBDelegator dbRx) {

        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_AND_PROCESS_CUSTOMIZATION_TIME)
                .get()
                .record(() ->
                        tlCustomizationCache.getCustomization(solutionId, contextMap.keySet(), eventClient,
                                contextLogger)
                                .flatMap(customizationPair -> processCustomization(customizationPair, solutionId,
                                        contextMap, packContext, pipelineRequestContextPack, dbRx)));
    }

    protected Single<PipelineRequestContextPack> getAndProcessCustomization(
            String solutionId,
            Map<String, List<PipelineRequestContext>> contextMap,
            TLDBDelegator.WriteContextPack packContext,
            PipelineRequestContextPack pipelineRequestContextPack,
            EventClientRx eventClientRx,
            TLDBDelegator dbRx) {

        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_AND_PROCESS_CUSTOMIZATION_TIME)
                .get()
                .record(() ->
                        tlCustomizationCache.getCustomization(solutionId, contextMap.keySet(), eventClientRx,
                                contextLogger)
                                .flatMap(customizationPair -> processCustomization(customizationPair, solutionId,
                                        contextMap, packContext, pipelineRequestContextPack, dbRx)));
    }

    protected Single<PipelineRequestContextPack> processCustomization(
            Pair<Map<Pair<String, String>, TLCustomizationCache.Customization>, List<String>> customizationPair,
            String solutionId,
            Map<String, List<PipelineRequestContext>> contextMap,
            TLDBDelegator.WriteContextPack packContext,
            PipelineRequestContextPack pipelineRequestContextPack,
            TLDBDelegator dbRx) {

        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();
        return Single.just(customizationPair)
                .flatMap(mapPair -> {
                    // right of the pair is schemas that are new and need to insert to tldb
                    contextLogger.debug("TLDBDelegator CustomizationProcessor: there are {} "
                            + "new schemas to insert to TLDB.", customizationPair.getRight().size());
                    if (customizationPair.getRight().size() != 0) {
                        return dbRx.insertSchema(customizationPair.getRight(), contextLogger)
                                .map(writeResults -> customizationPair);
                    }
                    return Single.just(mapPair);
                })
                .flatMap(mapPair -> {
                    Map<Pair<String, String>, TLCustomizationCache.Customization> customizationMap =
                            customizationPair.getLeft();

                    for (String schemaId : contextMap.keySet()) {
                        TLCustomizationCache.Customization customization =
                                customizationMap.get(new MutablePair<>(solutionId, schemaId));
                        SchemaRegistryInfo schemaRegistryInfo = customization.getSchemaRegistryInfo();
                        if (schemaRegistryInfo != null) {
                            packContext.getExtendedSchemaMap()
                                    .put(schemaId, new MutablePair<>(schemaRegistryInfo.schemaId,
                                            schemaRegistryInfo.schemaVersion));
                        }
                        List<PipelineRequestContext> pipelineRequestContextList = contextMap.get(schemaId);
                        for (PipelineRequestContext pipelineRequestContext : pipelineRequestContextList) {
                            // only if request has rule or data mesh is true, then we need to add it to
                            // context pack for further pipeline validation
                            String model = customization.getModel();
                            contextLogger.debug("TLDBDelegator CustomizationProcessor: data model for "
                                    + "schemaId: {} is {}", schemaId, model);
                            JsonNode jsonModel = null;
                            if (model != null) {
                                jsonModel = ProcessChainUtils.convertToJsonNode(customization.getModel());
                            }
                            if (ProcessChainUtils.isDeltaCalculationNeeded(
                                    customization.getBusinessRuleValidatorManager(), jsonModel)) {
                                pipelineRequestContext.setDataModel(jsonModel);
                                pipelineRequestContext.setBusinessRuleValidatorManager(
                                        customization.getBusinessRuleValidatorManager());
                                contextLogger.debug("TLDBDelegator CustomizationProcessor: "
                                                + "adding PayloadFromRequest: {}, "
                                                + "PayloadFromStore: {} to pipelineRequestContextPack",
                                        pipelineRequestContext.getPayloadFromRequest(),
                                        pipelineRequestContext.getPayloadFromStore());
                                pipelineRequestContextPack.getPipelineRequestContextList()
                                        .add(pipelineRequestContext);
                            }
                        }
                    }
                    return Single.just(pipelineRequestContextPack);
                });
    }

    protected void markPassToMetric(Map<FactGenerator.Action, List<String>> dataMap) {
        if (dataMap.containsKey(FactGenerator.Action.CREATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_INSERT_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.CREATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.UPDATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_UPDATE_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.UPDATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.DELETE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_DELETE_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.DELETE).size());
        }
    }

    protected void markFailureToMetric(Map<FactGenerator.Action, List<String>> dataMap) {
        if (dataMap.containsKey(FactGenerator.Action.CREATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_INSERT_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.CREATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.UPDATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_UPDATE_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.UPDATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.DELETE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_DELETE_REQUEST)
                    .get().increment(dataMap.get(FactGenerator.Action.DELETE).size());
        }
    }

    protected TLDBDelegator.ReadContextPack genNewReadContextPack() {
        return packContext(ReadContext.builder()
                .setKeyOnly(false)
                .setLuceneFieldsOnly(false)
                .build());
    }

    protected Single handleProcessorChainException(Throwable th) {
        DnpException dnpException;
        if (th instanceof DnpException) {
            dnpException = (DnpException) th;
        } else if (th instanceof WvReadException) {
            dnpException = readExceptionToDnpException((WvReadException) th);
        } else if (th instanceof WvClientException) {
            dnpException = new InternalServerErrorException("ProcessorChainException: unexpected client error.", th);
        } else {
            dnpException = new InternalServerErrorException("ProcessorChainException: unexpected error.", th);
        }
        return Single.error(dnpException);
    }

    protected static DnpException readExceptionToDnpException(WvReadException ex) {
        DnpException dnpException;
        WvReadException.Code code = ex.getCode() != null ? ex.getCode() : WvReadException.Code.UNKNOWN;
        switch (code) {
            case VALIDATION_ERROR:
                dnpException = new ValidationException(code.name(), ex);
                break;
            case FORBIDDEN:
                dnpException = new ForbiddenException(code.name(), ex);
                break;
            case NOT_FOUND:
                dnpException = new NotFoundException(code.name(), ex);
                break;
            case SERVER_BUSY:
                dnpException = new ServiceTemporaryUnavailableException(code.name(), ex);
                break;
            case SERVER_OTHERS:
            case UNKNOWN:
            default:
                dnpException = new InternalServerErrorException(code.name(), ex);
                break;
        }
        return dnpException;
    }
}
