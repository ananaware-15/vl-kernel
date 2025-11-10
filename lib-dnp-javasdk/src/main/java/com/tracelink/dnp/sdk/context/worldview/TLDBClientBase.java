package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyresponsev1.NetworkAdministrationGetTracelinkIdByCompanyResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyv1.NetworkAdministrationGetTracelinkIdByCompanyV1;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ReadResultEntryCache;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.util.DbUtils;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import io.reactivex.Single;
import org.apache.commons.collections4.map.HashedMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.MutableTriple;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.elasticsearch.common.Strings;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT;
import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils.toEffectiveSchemaId;

/**
 * Base for shared functionalities for tldb client delegators.
 */
public abstract class TLDBClientBase {

    protected abstract ContextLogger getContextLogger();

    protected abstract String getSolutionId();

    protected abstract String getUserId();

    protected abstract String getOwnerId();

    protected abstract String getContextualOwnerId();

    protected abstract String getProcessNetworkId();

    protected abstract Set<String> getProcessNetworkMemberships();

    protected abstract String getAppName();

    protected abstract Set<String> getRequesterMemberships();

    protected abstract boolean isLinking();

    protected abstract Set<String> getLinkingOff();

    protected abstract ConfigurationClient getConfigurationClient();

    protected abstract Single<Map<Triple<String, String, String>, TLCustomizationCache.Customization>>
                                getCustomization(String solutionId, List<Pair<String, String>> schemaIdsAndSubTypes,
                                                 ContextLogger contextLogger);

    protected abstract Single<Map<String, TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId,
            List<Pair<String, String>> schemaIdsAndSubTypes,
            Set<String> primaryObjectTypes,
            ContextLogger contextLogger) throws Exception;

    protected abstract Single<PipelineRequestContextPack> sendFactMessageRequest(
            PipelineRequestContextPack pipelineRequestContextPack);

    protected abstract Single<List<PipelineRequestContext>> sendFactMessagesForBatch(
            List<PipelineRequestContext> pipelineRequestContextList, ContextLogger contextLogger);

    protected TLCustomizationCache tlCustomizationCache;
    protected TLROTSchemaInfoCache tlrotSchemaInfoCache;
    protected WriteRequestProcessorChain writeRequestProcessorChain;
    protected TLDBMetricRegistry tldbMetricRegistry;
    private static final int CACHE_EXPIRE_SECONDS = 300;
    private static final Cache<String, String> TLID_CACHE = CacheBuilder.newBuilder()
            .expireAfterWrite(CACHE_EXPIRE_SECONDS, TimeUnit.SECONDS)
            .build();

    protected TLDBDelegator.WriteContextPack packContext(WriteContext writeContext) {
        String solutionId = getSolutionId();
        if (StringUtils.isEmpty(solutionId) && EnvironmentUtils.getValue("OPA_ENABLE", false)) {
            throw new RuntimeException("(TLDBClientBase#packContext): failed to get solutionId.");
        }
        return new TLDBDelegator.WriteContextPack()
                .setWriteContext(writeContext)
                .setContextLogger(getContextLogger())
                .setSolutionId(solutionId)
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setContextualOwnerId(getContextualOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setProcessNetworkMemberships(getProcessNetworkMemberships())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff())
                .setBaseObjectType(getBaseObjectType(writeContext.getDnpContextRx()))
                .setBusinessObject(getBusinessObject(writeContext.getDnpContextRx()))
                .setTlId(getTLIDForContextualOwnerID(getContextualOwnerId()));
    }

    protected TLDBDelegator.ReadContextPack packContext(ReadContext readContext) {
        return new TLDBDelegator.ReadContextPack()
                .setReadContext(readContext)
                .setContextLogger(getContextLogger())
                .setSolutionId(getSolutionId())
                .setUserId(getUserId())
                .setOwnerId(getOwnerId())
                .setContextualOwnerId(getContextualOwnerId())
                .setProcessNetworkId(getProcessNetworkId())
                .setProcessNetworkMemberships(getProcessNetworkMemberships())
                .setRequesterMemberships(getRequesterMemberships())
                .setLinking(isLinking())
                .setLinkingOff(getLinkingOff())
                .setBusinessObject(getBusinessObject(readContext.getDnpContextRx()))
                .setBaseObjectType(getBaseObjectType(readContext.getDnpContextRx()))
                .setPartnerNetworkNodeId(getPartnerNetworkNodeId(readContext.getDnpContextRx()));
    }

    protected String getBusinessObject(Optional<DnpContextRx> dnpContextRx) {
        return dnpContextRx.map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::businessObject)
                .orElse(null);
    }

    protected String getBaseObjectType(Optional<DnpContextRx> dnpContextRx) {
        return dnpContextRx.map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::baseObjectType)
                .orElse(null);
    }

    /**
     * Extracts the partner network node ID from the DNP context.
     *
     * This method navigates through the optional DNP context hierarchy to retrieve
     * the partner network node ID from the event headers. If any part of the chain
     * is null or empty, it returns null.
     *
     * @param dnpContextRx the optional DNP context containing headers and event information
     * @return the partner network node ID if present in the context hierarchy, null otherwise
     */
    private String getPartnerNetworkNodeId(Optional<DnpContextRx> dnpContextRx) {
        return dnpContextRx.map(DnpContextRx::headers)
                .map(Headers::event)
                .map(EventHeaders::partnerNetworkNodeId)
                .orElse(null);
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

    protected Single<Map<FactGenerator.Action, List<String>>> getDataMapWithActionType(List<String> updateDocJsons,
                                                                                       List<String> createDocJsons) {
        Map<FactGenerator.Action, List<String>> dataMap = new HashedMap<>();
        return Single.just(dataMap)
                .map(m -> {
                    m.put(FactGenerator.Action.UPDATE, updateDocJsons);
                    m.put(FactGenerator.Action.CREATE, createDocJsons);
                    return dataMap;
                });
    }

    /**
     * Rx implementation
     * This function will do the following:
     * 1. prepare PipelineRequestContext based on each request data
     * 2. get saved data from TLDB and set to PipelineRequestContext if needed
     * 3. get customization from Redis and set to PipelineRequestContext
     * 4. use PipelineRequestContext to do business rule validation and fact message generation
     * through writeRequestProcessorChain
     * 5. publish fact message
     * 6. mark metrics
     *
     * @param dataMap     - data map with Action type as key, and list of json data as value
     * @param packContext - WriteContextPack
     * @param dbRx        - TLDBDelegator
     * @return - pipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> requestProcessorChain(
            Map<FactGenerator.Action, List<String>> dataMap, TLDBDelegator.WriteContextPack packContext,
            TLDBDelegator dbRx, Map<String, String> primaryKeyContextualOwnerIdMap,
            Map<String, String> idToOperationMap) {
        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> contextualOwnerIdForCreateActions(ctx,
                        dataMap.getOrDefault(FactGenerator.Action.CREATE, null),
                        primaryKeyContextualOwnerIdMap, packContext))
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx,
                        primaryKeyContextualOwnerIdMap, idToOperationMap, null))
                .flatMap(ctx -> dbRx.validateSubTypeField(ctx, contextMap, contextLogger))
                .flatMap(ctx -> getAndProcessCustomizationAndROT(packContext.getSolutionId(), contextMap, packContext,
                        ctx, dbRx))
                .flatMap(ctx -> handleCustomizationThroughProcessorChain(contextLogger, ctx))
                .flatMap(this::publishFactMessage)
                .map(ctx -> {
                    markPassToMetric(dataMap);
                    return ctx;
                })
                .onErrorResumeNext(e -> {
                    markFailureToMetric(dataMap);
                    return TLDBDelegator.toSingleDnpException(e);
                });
    }

    /**
     * Rx implementation
     * This function will do the following:
     * 1. prepare PipelineRequestContext based on each request data
     * 2. get saved data from TLDB and set to PipelineRequestContext if needed
     * 3. get customization from Redis and set to PipelineRequestContext
     * 4. use PipelineRequestContext to do business rule validation and fact message generation
     * through writeRequestProcessorChain
     * 5. publish fact message
     * 6. mark metrics
     *
     * @param dataMap     - data map with Action type as key, and list of json data as value
     * @param packContext - WriteContextPack
     * @param dbRx        - TLDBDelegator
     * @param readResultEntryCache - cache stores pk to readResultEntry
     * @return - pipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> requestProcessorChain(
            Map<FactGenerator.Action, List<String>> dataMap, TLDBDelegator.WriteContextPack packContext,
            TLDBDelegator dbRx, Map<String, String> primaryKeyContextualOwnerIdMap,
            Map<String, String> idToOperationMap, ReadResultEntryCache readResultEntryCache) {
        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> contextualOwnerIdForCreateActions(ctx,
                        dataMap.getOrDefault(FactGenerator.Action.CREATE, null),
                        primaryKeyContextualOwnerIdMap, packContext))
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx,
                        primaryKeyContextualOwnerIdMap, idToOperationMap, readResultEntryCache))
                .flatMap(ctx -> dbRx.validateSubTypeField(ctx, contextMap, contextLogger))
                .flatMap(ctx -> getAndProcessCustomizationAndROT(packContext.getSolutionId(), contextMap, packContext,
                        ctx, dbRx))
                .flatMap(ctx -> handleCustomizationThroughProcessorChain(contextLogger, ctx))
                .flatMap(this::publishFactMessage)
                .map(ctx -> {
                    markPassToMetric(dataMap);
                    return ctx;
                })
                .onErrorResumeNext(e -> {
                    markFailureToMetric(dataMap);
                    return TLDBDelegator.toSingleDnpException(e);
                });
    }

    protected Single<PipelineRequestContextPack> contextualOwnerIdForCreateActions(
            PipelineRequestContextPack ctx, List<String> jsons,
            Map<String, String> primaryKeyContextualOwnerIdMap,
            TLDBDelegator.WriteContextPack packContext) throws Exception {
        //Put contextualOwnerIds in map for create requests
        if (jsons == null) {
            return Single.just(ctx);
        }
        List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(jsons);
        for (JsonNode jsonNode : jsonNodes) {
            primaryKeyContextualOwnerIdMap.put(DbUtils.generatePrimaryKey(ProcessChainUtils.extractSchemaId(jsonNode),
                    ProcessChainUtils.extractId(jsonNode)),
                    packContext.getContextualOwnerId());
        }
        return Single.just(ctx);
    }

    protected Single<PipelineRequestContextPack> prepareToGetCustomization(
            Map<FactGenerator.Action, List<String>> map,
            Map<String, List<PipelineRequestContext>> contextMap,
            Map<String, PipelineRequestContext> primaryKeyMap,
            TLDBDelegator.WriteContextPack packContext) {

        ContextLogger contextLogger = packContext.getContextLogger();

        PipelineRequestContextPack pipelineRequestContextPack =
                ProcessChainUtils.createPipelineRequestContextPack(contextLogger);
        contextLogger.debug("TLDBDelegator prepareToGetCustomization: there are {} type of requests to process.",
                map.size());
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PREPARE_TO_GET_CUSTOMIZATION_TIME)
                .record(() -> Single.just(map)
                        .flatMap(jsonMap -> {
                            String solutionId = packContext.getSolutionId();
                            for (FactGenerator.Action type : jsonMap.keySet()) {
                                if (type.equals(FactGenerator.Action.CREATE)) {
                                    checkMaxPayloadSize(jsonMap.get(type), contextLogger);
                                    processCreateRequest(jsonMap.get(type), contextLogger, contextMap, solutionId);
                                } else if (type.equals(FactGenerator.Action.UPDATE)) {
                                    checkMaxPayloadSize(jsonMap.get(type), contextLogger);
                                    processUpdateRequest(jsonMap.get(type), contextLogger, contextMap,
                                            primaryKeyMap, solutionId);
                                } else if (type.equals(FactGenerator.Action.DELETE)) {
                                    processDeleteRequest(jsonMap.get(type), contextLogger, contextMap,
                                            primaryKeyMap, solutionId);
                                } else {
                                    throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                                            "ProcessorChain: unsupported operation.");
                                }
                            }
                            contextLogger.debug("ProcessorChain: contextMap size: {}", contextMap.size());
                            return Single.just(pipelineRequestContextPack);
                        })
                );
    }

    protected void processCreateRequest(List<String> jsons,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap,
                                        String solutionId) throws Exception {
        List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(jsons);
        for (JsonNode jsonNode : jsonNodes) {
            contextLogger.debug("ProcessorChain-createRequest: processing jsonNode: {}", jsonNode);
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_INSERT_REQUEST).increment();
            // get payload node for delta calculation
            JsonNode payloadNode = ProcessChainUtils.getDataNode(jsonNode);
            contextLogger.debug("ProcessorChain-createRequest: processing payloadNode: {}", payloadNode);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            // the whole object
            pipelineRequestContext.setObjectFromRequest(jsonNode);
            pipelineRequestContext.setObjectFromStore(ProcessChainUtils.createEmptyNode());

            // data node only
            pipelineRequestContext.setPayloadFromRequest(payloadNode);
            // no data from store since it is a create request
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());

            pipelineRequestContext.setAction(FactGenerator.Action.CREATE);
            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
            if (schemaId == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schemaId is missing from data.");
            }
            int schemaVersion = ProcessChainUtils.extractSchemaVersion(jsonNode);
            if (schemaVersion == -1) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schema version is invalid from data.");
            }
            var subType = ProcessChainUtils.extractSubType(jsonNode);
            pipelineRequestContext.setObjectSchemaVersion(schemaVersion);
            pipelineRequestContext.setObjectSchemaName(schemaId);
            pipelineRequestContext.setSubType(subType);
            pipelineRequestContext.setSolutionId(solutionId);
            setReasonForChange(pipelineRequestContext);
            setOnBehalfOfApplication(pipelineRequestContext);
            contextLogger.debug("ProcessorChain InsertProcessor: extracted schemaId: {}, schemaVersion: {}",
                    schemaId, schemaVersion);
            String id = ProcessChainUtils.extractId(jsonNode);
            if (id == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: id is invalid from data.");
            }
            pipelineRequestContext.setObjectId(id);
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
        }
    }

    protected void processUpdateRequest(List<String> jsons,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap,
                                        Map<String, PipelineRequestContext> primaryKeyMap,
                                        String solutionId) throws Exception {
        List<JsonNode> jsonNodes = ProcessChainUtils.convertToJsonNode(jsons);
        for (JsonNode jsonNode : jsonNodes) {
            contextLogger.debug("ProcessorChain-updateRequest: processing jsonNode: {}", jsonNode);
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_UPDATE_REQUEST).increment();
            JsonNode payloadNode = ProcessChainUtils.getDataNode(jsonNode);
            contextLogger.debug("ProcessorChain-updateRequest: processing payloadNode: {}", payloadNode);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            // the whole object
            pipelineRequestContext.setObjectFromRequest(jsonNode);
            pipelineRequestContext.setObjectFromStore(ProcessChainUtils.createEmptyNode());

            // data node only
            // setup empty node for now
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setPayloadFromRequest(payloadNode);
            pipelineRequestContext.setAction(FactGenerator.Action.UPDATE);
            String schemaId = toEffectiveSchemaId(ProcessChainUtils.extractSchemaId(jsonNode));
            if (schemaId == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schemaId is missing from data.");
            }
            int schemaVersion = ProcessChainUtils.extractSchemaVersion(jsonNode);
            if (schemaVersion == -1) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: schema version is invalid from data.");
            }
            var subType = ProcessChainUtils.extractSubType(jsonNode);
            pipelineRequestContext.setObjectSchemaVersion(schemaVersion);
            pipelineRequestContext.setObjectSchemaName(schemaId);
            pipelineRequestContext.setSubType(subType);
            pipelineRequestContext.setSolutionId(solutionId);
            setReasonForChange(pipelineRequestContext);
            setOnBehalfOfApplication(pipelineRequestContext);
            contextLogger.debug("ProcessorChain UpdateProcessor: extracted schemaId: {}, schemaVersion: {}",
                    schemaId, schemaVersion);
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
            String id = ProcessChainUtils.extractId(jsonNode);
            if (id == null) {
                throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                        "ProcessorChain: id is invalid from data.");
            }
            String primaryKey = DbUtils.generatePrimaryKey(schemaId, id);
            pipelineRequestContext.setObjectId(id);
            contextLogger.debug("ProcessorChain UpdateProcessor: generated primaryKey: {} "
                    + "for payload.", primaryKey);
            primaryKeyMap.put(primaryKey, pipelineRequestContext);
        }
    }

    protected void processDeleteRequest(List<String> keys,
                                        ContextLogger contextLogger,
                                        Map<String, List<PipelineRequestContext>> contextMap,
                                        Map<String, PipelineRequestContext> primaryKeyMap,
                                        String solutionId) {

        for (String key : keys) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_DELETE_REQUEST).increment();
            // get schemaId from primaryKey
            String[] split = key.split("#");
            String schemaId = toEffectiveSchemaId(split[0]);
            contextLogger.debug("TLDBDelegator DeleteProcessor: extracted schemaId: {}.", schemaId);
            PipelineRequestContext pipelineRequestContext = new PipelineRequestContext();
            // the whole object

            pipelineRequestContext.setObjectFromRequest(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setObjectFromStore(ProcessChainUtils.createEmptyNode());

            // data node only
            // set empty node for now
            pipelineRequestContext.setPayloadFromStore(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setPayloadFromRequest(ProcessChainUtils.createEmptyNode());
            pipelineRequestContext.setAction(FactGenerator.Action.DELETE);
            pipelineRequestContext.setObjectSchemaName(schemaId);
            pipelineRequestContext.setSolutionId(solutionId);
            setReasonForChange(pipelineRequestContext);
            setOnBehalfOfApplication(pipelineRequestContext);
            if (split.length > 1) {
                pipelineRequestContext.setObjectId(toEffectiveSchemaId(split[1]));
            } else {
                contextLogger.warn("TLDBDelegator DeleteProcessor: key is invalid {}.", key);
            }
            // setup map for relationship primaryKey -> context
            primaryKeyMap.put(toEffectiveKey(key), pipelineRequestContext);
            // setup map for relationship schemaId -> list of context
            contextMap.computeIfAbsent(schemaId, k -> new ArrayList<>());
            contextMap.get(schemaId).add(pipelineRequestContext);
        }
    }

    protected Single<PipelineRequestContextPack> getStoredDataFromDB(
            ContextLogger contextLogger,
            Map<String, PipelineRequestContext> primaryKeyMap,
            PipelineRequestContextPack pipelineRequestContextPack,
            TLDBDelegator dbRx,
            Map<String, String> primaryKeyContextualOwnerIdMap,
            Map<String, String> idToOperationMap, ReadResultEntryCache readResultEntryCache) {

        TLDBDelegator.ReadContextPack readContextPack = genNewReadContextPack();
        contextLogger.debug("TLDBDelegator getStoredDataProcessor: there are {} keys to find from TLDB.",
                primaryKeyMap.size());
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_STORED_DATA_FROM_DB_TIME)
                .record(() -> {
                    List<String> primaryKeysToSearch;
                    try {
                        if (readResultEntryCache != null) {
                            primaryKeysToSearch = primaryKeyMap.keySet().stream()
                                    .peek(key -> {
                                        ReadResultEntry entry = readResultEntryCache.get(key);
                                        if (entry != null) {
                                            try {
                                                updateMaps(contextLogger, entry, primaryKeyMap, idToOperationMap,
                                                        primaryKeyContextualOwnerIdMap);
                                            } catch (Exception e) {
                                                throw new RuntimeException(e);
                                            }
                                        }
                                    })
                                    .filter(key -> readResultEntryCache.get(key) == null)
                                    .collect(Collectors.toList());
                        } else {
                            primaryKeysToSearch = new ArrayList<>(primaryKeyMap.keySet());
                        }
                    } catch (RuntimeException e) {
                        String msg = e.getMessage();
                        if (msg != null && msg.contains("ProcessorChain: schema version is invalid from")) {
                            return Single.error(new WvDbException(WvDbException.Code.VALIDATION_ERROR, msg));
                        } else if (msg != null && msg.contains("must be same as the previous one")) {
                            return Single.error(new BadRequestException(msg));
                        } else {
                            return Single.error(new RuntimeException(msg));
                        }
                    }

                    // only when there are update and delete requests, need to get data from TLDB
                    if (!primaryKeysToSearch.isEmpty()) {
                        return dbRx.getMany(primaryKeysToSearch, readContextPack)
                                .map(ReadResult::documents)
                                .flatMap(entryList -> {
                                    contextLogger.debug("TLDBDelegator getStoredDataProcessor: received {} "
                                            + "records from TLDB.", entryList.size());
                                    for (ReadResultEntry readResultEntry : entryList) {
                                        updateMaps(contextLogger,
                                                readResultEntry,
                                                primaryKeyMap,
                                                idToOperationMap,
                                                primaryKeyContextualOwnerIdMap);
                                    }
                                    return Single.just(pipelineRequestContextPack);
                                });
                    }
                    return Single.just(pipelineRequestContextPack);
                });
    }

    protected void updateMaps(ContextLogger contextLogger,
                            ReadResultEntry readResultEntry,
                            Map<String, PipelineRequestContext> primaryKeyMap,
                            Map<String, String> idToOperationMap,
                            Map<String, String> primaryKeyContextualOwnerIdMap) throws Exception {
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
            PipelineRequestContext pipelineRequestContext = primaryKeyMap
                    .get(primaryKey);
            // this is data node only
            pipelineRequestContext.setPayloadFromStore(dataNode);
            // this is the whole object
            pipelineRequestContext.setObjectFromStore(jsonNode);

            // Check if the action is "UPDATE"
            if (pipelineRequestContext.getAction()
                    .equals(FactGenerator.Action.UPDATE)) {
                if (idToOperationMap != null) {
                    String id = pipelineRequestContext.getObjectFromRequest()
                            .get(JsonAttributes.ID)
                            .asText();
                    contextLogger.debug("id from pipelineRequestContext: {}", id);
                    idToOperationMap.put(id, "update");
                }
                // Extract the stored and requested subtypes
                String storedSubType = ProcessChainUtils.extractSubType(jsonNode);
                String requestedSubType = ProcessChainUtils
                        .extractSubType(pipelineRequestContext.getObjectFromRequest());

                // Compare the subtypes and throw a BadRequestException
                // if they are not equal
                if (!Objects.equals(storedSubType, requestedSubType)) {
                    throw new BadRequestException("Invalid subType=\""
                            + requestedSubType
                            + "\" for primaryKey="
                            + getPrimaryKey(pipelineRequestContext)
                            + " : must be same as the previous one");
                }
            }

            if (pipelineRequestContext.getAction()
                    .equals(FactGenerator.Action.DELETE)) {
                if (idToOperationMap != null) {
                    String id = pipelineRequestContext.getObjectFromStore()
                            .get(JsonAttributes.ID)
                            .asText();
                    contextLogger.debug("id from pipelineRequestContext: {}", id);
                    idToOperationMap.put(id, "delete");
                }
                int schemaVersion = ProcessChainUtils.extractSchemaVersion(jsonNode);
                if (schemaVersion == -1) {
                    throw new WvDbException(WvDbException.Code.VALIDATION_ERROR,
                            "ProcessorChain: schema version is invalid from "
                                    + "stored data.");
                }
                contextLogger.debug("TLDBDelegator DeleteProcessor: "
                        + "extracted schemaVersion: {}.", schemaVersion);
                pipelineRequestContext.setObjectSchemaVersion(schemaVersion);
                String subType = ProcessChainUtils.extractSubType(jsonNode);
                pipelineRequestContext.setSubType(subType);
            }

            //Put the contextualOwnerId read from the store into the map
            JsonNode contextualOwnerIdJsonNode =
                    jsonNode.get(BaseWorldviewClient.CONTEXTUAL_OWNER_ID);
            if (contextualOwnerIdJsonNode != null
                    && !contextualOwnerIdJsonNode.isNull()) {
                primaryKeyContextualOwnerIdMap.put(primaryKey,
                        contextualOwnerIdJsonNode.asText());
            }

        }
    }

    /**
     * To form the TLDB primary key (object schema name and object ID with a '#' separator)
     * from provided {@link PipelineRequestContext}
     *
     * @param pipelineRequestContext the PipelineRequestContext object that contains the object schema name
     *                               and object ID
     * @returna string representation of the primary key
     */
    private String getPrimaryKey(PipelineRequestContext pipelineRequestContext) {
        return pipelineRequestContext.getObjectSchemaName() + "#" + pipelineRequestContext.getObjectId();
    }


    protected Single<TLDBDelegator> getCustomizationSchemasForQuery(
            TLDBDelegator dbRx, Query query, TLDBDelegator.ReadContextPack contextPack) {
        Try<String> schemaIdTry = SchemaUtils.extractSchemaId(query);
        if (schemaIdTry.isSuccess()) {
            String schemaId = WorldviewDatabaseUtils.toEffectiveSchemaId(schemaIdTry.get());
            var schemaIdsAndSubTypes = List.of(Pair.of(schemaId, TLCustomizationCache.TL_ALL_SUB_TYPES));
            return getCustomization(getSolutionId(),
                    schemaIdsAndSubTypes,
                    getContextLogger())
                    .flatMap(customizationMap -> {
                        var schemaRegistryInfo = customizationMap.values().stream()
                                .filter(customization -> !customization.isBaseSchema())
                                .map(TLCustomizationCache.Customization::getSchemaRegistryInfo)
                                .collect(Collectors.toList());
                        if (!schemaRegistryInfo.isEmpty()) {
                            return dbRx.insertSchema(schemaRegistryInfo, getContextLogger())
                                    .flatMap(writeResults -> {
                                        dbRx.populateSubtypeLuceneFields(query, schemaRegistryInfo, contextPack);
                                        return Single.just(dbRx);
                                    });
                        }
                        return Single.just(dbRx);
                    });
        }
        return Single.just(dbRx);
    }

    /**
     * Fetches and processes customizations and ROT based on the provided solution ID and context map.
     *
     * @param solutionId                 The solution ID.
     * @param contextMap                 The context map.
     * @param packContext                The write context pack.
     * @param pipelineRequestContextPack The pipeline request context pack.
     * @param dbRx                       The database delegator.
     * @return A Single emitting the processed PipelineRequestContextPack.
     */
    protected Single<PipelineRequestContextPack> getAndProcessCustomizationAndROT(
            String solutionId,
            Map<String, List<PipelineRequestContext>> contextMap,
            TLDBDelegator.WriteContextPack packContext,
            PipelineRequestContextPack pipelineRequestContextPack,
            TLDBDelegator dbRx) {

        ContextLogger contextLogger = packContext.getContextLogger();
        String effectiveSolutionId = PropertiesUtils.isLocal() ? "" : solutionId;
        List<Pair<String, String>> schemaIdsAndSubTypes = contextMap.entrySet().stream().flatMap(entry ->
                entry.getValue().stream()
                        .filter(context -> !(context.getAction().equals(FactGenerator.Action.DELETE)
                                && context.getObjectFromStore().isEmpty()))
                        .map(context -> Pair.of(entry.getKey(), context.getSubType())))
                .collect(Collectors.toList());
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_GET_AND_PROCESS_CUSTOMIZATION_TIME)
                .record(() ->
                        getCustomization(effectiveSolutionId, schemaIdsAndSubTypes, contextLogger))
                .flatMap(customizationMap -> {
                    Map<String, String> singleSubTypeMap = new HashMap<>();
                    Set<String> primaryObjectTypes = new HashSet<>();

                    // Process customizationMap to find single subType Schema
                    customizationMap.forEach((key, value) -> {
                        // Collect all primary objectType
                        if (value.isPrimaryObjectType()) {
                            primaryObjectTypes.add(key.getMiddle());
                        }
                        // If subType is null
                        if (key.getRight() == null) {
                            contextLogger.debug("getAndProcessCustomizationAndROT subType is null & schemaId : {}",
                                    key.getMiddle());
                            SchemaRegistryInfo schemaRegistryInfo = value.getSchemaRegistryInfo();
                            if (schemaRegistryInfo != null) {
                                // In case of single subType case, schemaId set in schemaRegistryInfo is
                                // actually subType Name
                                String schemaId = schemaRegistryInfo.getSchemaId();
                                contextLogger.debug("getAndProcessCustomizationAndROT subType is null & "
                                        + "schemaRegistryInfo schemaId: {}", schemaId);
                                if (schemaId != null && schemaId.contains(":ext_")) {
                                    String[] parts = schemaId.split(":");
                                    if (parts.length > 1 && parts[1].startsWith("ext_")) {
                                        singleSubTypeMap.put(key.getMiddle(), parts[1]);
                                        schemaIdsAndSubTypes.add(Pair.of(key.getMiddle(), parts[1]));
                                    }
                                }
                            }
                        }
                    });

                    contextLogger.debug("getAndProcessCustomizationAndROT singleSubTypeMap {}", singleSubTypeMap);
                    contextLogger.debug("getAndProcessCustomizationAndROT schemaIdsAndSubTypes {}",
                            schemaIdsAndSubTypes);

                    // Combine results into a Pair
                    return getROTSchemaInfo(effectiveSolutionId, schemaIdsAndSubTypes,
                            primaryObjectTypes, contextLogger)
                            .map(rotSchemaInfoMap -> Triple.of(customizationMap, rotSchemaInfoMap, singleSubTypeMap));
                })
                .flatMap(triple -> processCustomizationAndROT(triple.getLeft(),
                        triple.getMiddle(),
                        triple.getRight(),
                        effectiveSolutionId, contextMap, packContext,
                        pipelineRequestContextPack, dbRx));
    }

    protected Single<PipelineRequestContextPack> processCustomizationAndROT(
            Map<Triple<String, String, String>, TLCustomizationCache.Customization> customizationMap,
            Map<String, TLROTSchemaInfoCache.ROTSchemaInfo> rotSchemaInfoMap,
            Map<String, String> singleSubTypeMap,
            String solutionId,
            Map<String, List<PipelineRequestContext>> contextMap,
            TLDBDelegator.WriteContextPack packContext,
            PipelineRequestContextPack pipelineRequestContextPack,
            TLDBDelegator dbRx) {

        ContextLogger contextLogger = packContext.getContextLogger();
        return Single.just(customizationMap)
                .doOnSuccess(ignored -> {
                    // only insert custom schemas, skip any base schemas
                    var schemaRegistryInfo = customizationMap.values().stream()
                            .filter(customization -> !customization.isBaseSchema())
                            .map(TLCustomizationCache.Customization::getSchemaRegistryInfo)
                            .collect(Collectors.toList());
                    // left of the pair is schemaRegistryInfo that are new and need to insert to tldb
                    contextLogger.debug("TLDBDelegator CustomizationProcessor: there are {} "
                            + "new schemas to insert to TLDB.", schemaRegistryInfo.size());
                    if (!schemaRegistryInfo.isEmpty()) {
                        dbRx.getInternalDatabase().getSchemaManager().loadSchema(schemaRegistryInfo);
                    }
                })
                .flatMap(map -> {
                    for (String schemaId : contextMap.keySet()) {
                        for (var pipelineRequestContext : contextMap.get(schemaId)) {
                            var subType = pipelineRequestContext.getSubType();
                            TLCustomizationCache.Customization customization =
                                    customizationMap.get(new MutableTriple<>(solutionId, schemaId, subType));
                            if (customization == null) {
                                contextLogger.debug("TLDBDelegator CustomizationProcessor: no customization found for "
                                        + "base schemaId: {} and subType {}", schemaId, subType);
                                continue;
                            }
                            String subTypeOrDefault = subType != null ? subType : singleSubTypeMap
                                    .getOrDefault(schemaId, null);
                            String key = TLROTSchemaInfoCache.genKey(solutionId, schemaId, subTypeOrDefault);
                            SchemaRegistryInfo schemaRegistryInfo = customization.getSchemaRegistryInfo();
                            if (schemaRegistryInfo != null && !customization.isBaseSchema()) {
                                contextLogger.debug("TLDBDelegator CustomizationProcessor: adding schemaRegistryInfo "
                                                + "for schemaId: {}, and schemaVersion: {}, content: {}",
                                        schemaRegistryInfo.getSchemaId(), schemaRegistryInfo.getSchemaVersion(),
                                        schemaRegistryInfo.getSchemaContent());
                                packContext.getSubTypeMap()
                                        .put(Pair.of(schemaId, subType), Triple.of(
                                                schemaRegistryInfo.getSchemaId(),
                                                schemaRegistryInfo.getSchemaVersion(),
                                                schemaRegistryInfo.getSubVersion()));
                            }
                            TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo = rotSchemaInfoMap.get(key);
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
                                    customization.getBusinessRuleValidatorManager(),
                                    rotSchemaInfo != null ? rotSchemaInfo.getFieldRuleValidatorManager() : null,
                                    jsonModel)) {
                                pipelineRequestContext.setDataModel(jsonModel);
                                pipelineRequestContext.setRuleValidatorManager(
                                        rotSchemaInfo != null
                                                ? rotSchemaInfo.getFieldRuleValidatorManager()
                                                : customization.getBusinessRuleValidatorManager()
                                );
                                contextLogger.debug(
                                        rotSchemaInfo != null
                                                ? "FieldRuleValidatorManager is set in pipelineRequestContext"
                                                : "BusinessRuleValidatorManager is set in pipelineRequestContext"
                                );
                                contextLogger.debug("TLDBDelegator CustomizationProcessor: "
                                                + "adding PayloadFromRequest: {}, "
                                                + "PayloadFromStore: {} to pipelineRequestContextPack",
                                        pipelineRequestContext.getPayloadFromRequest(),
                                        pipelineRequestContext.getPayloadFromStore());
                                Boolean isAudited = ProcessChainUtils.isAudited(jsonModel);
                                contextLogger.debug("TLDBClientBase object level isAudited flag value is : {}",
                                        isAudited);
                                pipelineRequestContext.setIsAudited(isAudited);

                                Boolean isSemanticSearchEnabled = ProcessChainUtils.isSemanticSearchEnabled(jsonModel);
                                pipelineRequestContext.setSemanticSearchEnabled(isSemanticSearchEnabled);

                                pipelineRequestContextPack.getPipelineRequestContextList()
                                        .add(pipelineRequestContext);
                            } else {
                                contextLogger.debug("DeltaCalculationNeeded is not needed so "
                                        + "RuleValidatorManager is not getting set");
                            }

                        }
                    }
                    return Single.just(pipelineRequestContextPack);
                });
    }

    protected String getTLIDForStandardPickList(TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo,
                                                String contextualOwnerId) {

        if (rotSchemaInfo == null) {
            return null;
        }

        Map<String, JsonNode> tlFieldTypeMap = rotSchemaInfo.getFieldType();
        for (Map.Entry<String, JsonNode> tlFieldType : tlFieldTypeMap.entrySet()) {
            var fieldName = tlFieldType.getKey();
            var fieldType = tlFieldType.getValue().findValue("fieldType").textValue();
            if (fieldType.equals("rftStandardPickList")) {
                var ftProperties = tlFieldType.getValue().findValue("ftProperties");
                if (ftProperties == null || ftProperties.isEmpty()) {
                    getContextLogger().debug(" ftProperties not found for field for field " + fieldName);
                } else {
                    String standardPickListScope = null;
                    if (ftProperties.get("standardPickListName") != null) {
                        if (ftProperties.get("standardPickListScope") != null) {
                            standardPickListScope = ftProperties.get("standardPickListScope").asText();
                        }
                    }
                    getContextLogger().debug("getTLIDForStandardPickList standardPickListScope: {} ",
                            standardPickListScope);

                    if ("COMPANY".equals(standardPickListScope)) {
                        getContextLogger().debug("COMPANY Scope, contextualOwnerId: {}", contextualOwnerId);
                        NetworkAdministrationGetTracelinkIdByCompanyV1 request =
                                new NetworkAdministrationGetTracelinkIdByCompanyV1();
                        request.setNetworkNodeId(contextualOwnerId);
                        String tlId = getTLIDForContextualOwnerID(contextualOwnerId);
                        getContextLogger().debug("COMPANY Scope, contextualOwnerId: {}, tlId: {}",
                                contextualOwnerId, tlId);
                        if (Strings.isNullOrEmpty(tlId)) {
                            getContextLogger().error("Failed to retrieve TLID for COMPANY scope. ", fieldName);
                            throw new RuntimeException("Failed to fetch TLID for COMPANY scope");
                        }
                        return tlId.contains(":") ? tlId.split(":")[0] : tlId;
                    }
                }
            }
        }
        return null;
    }

    private String getTLIDForContextualOwnerID(String contextualOwnerId) {
        if (Strings.isNullOrEmpty(contextualOwnerId)) {
            return null;
        }

        String tlId = TLID_CACHE.getIfPresent(contextualOwnerId);
        if (tlId != null) {
            return tlId;
        }
        NetworkAdministrationGetTracelinkIdByCompanyV1 request =
                new NetworkAdministrationGetTracelinkIdByCompanyV1();
        request.setNetworkNodeId(contextualOwnerId);
        try {
            tlId = getTLID(request).getTracelinkId();
            getContextLogger().debug("COMPANY Scope, contextualOwnerId: {}, tlId: {}",
                    contextualOwnerId, tlId);
            String tlIdResult = tlId.contains(":") ? tlId.split(":")[0] : tlId;
            TLID_CACHE.put(contextualOwnerId, tlIdResult);
            return tlIdResult;
        } catch (Exception ex) {
            getContextLogger().error("Failed to retrieve TLID scope. "
                    + ", Error: {}", ex.getMessage(), ex);
        }
        return tlId;
    }

    protected abstract NetworkAdministrationGetTracelinkIdByCompanyResponseV1 getTLID(
            NetworkAdministrationGetTracelinkIdByCompanyV1 request);

    protected Single<PipelineRequestContextPack> handleCustomizationThroughProcessorChain(
            ContextLogger logger,
            PipelineRequestContextPack contextPack) {

        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum
                .TOTAL_HANDLE_CUSTOMIZATION_THROUGH_PROCESSOR_CHAIN_TIME)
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

    protected Single<PipelineRequestContextPack> publishFactMessage(
            PipelineRequestContextPack pipelineRequestContextPack) {
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PUBLISH_FACT_MESSAGE_TIME)
                .record(() -> Single.just(pipelineRequestContextPack)
                        .flatMap(this::sendFactMessageRequest));
    }

    protected void markPassToMetric(Map<FactGenerator.Action, List<String>> dataMap) {
        if (dataMap.containsKey(FactGenerator.Action.CREATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_INSERT_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.CREATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.UPDATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_UPDATE_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.UPDATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.DELETE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PASSED_DELETE_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.DELETE).size());
        }
    }

    protected void markFailureToMetric(Map<FactGenerator.Action, List<String>> dataMap) {
        if (dataMap.containsKey(FactGenerator.Action.CREATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_INSERT_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.CREATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.UPDATE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_UPDATE_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.UPDATE).size());
        }
        if (dataMap.containsKey(FactGenerator.Action.DELETE)) {
            tldbMetricRegistry.getCounter(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_FAILED_DELETE_REQUEST)
                    .increment(dataMap.get(FactGenerator.Action.DELETE).size());
        }
    }

    protected TLDBDelegator.ReadContextPack genNewReadContextPack() {
        return packContext(ReadContext.builder()
                .setKeyOnly(false)
                .setLuceneFieldsOnly(false)
                .build());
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

    protected void setReasonForChange(PipelineRequestContext pipelineRequestContext) {
        //TODO: for now it is empty string, will need to change it later on, talk to Vivek
        pipelineRequestContext.setReasonForChange("");
    }

    protected void setOnBehalfOfApplication(PipelineRequestContext pipelineRequestContext) {
        String contextualOwnerId = getContextualOwnerId();
        String ownerId = getOwnerId();
        if (contextualOwnerId != null && ownerId != null && !contextualOwnerId.equals(ownerId)) {
            pipelineRequestContext.setOnBehalfOfApplication(getAppName());
        } else {
            pipelineRequestContext.setOnBehalfOfApplication("");
        }
    }

    protected long calculatePayloadSizeKB(List<String> jsons) {
        long totalSizeInBytes = 0;
        for (String json : jsons) {
            long sizeInBytes = json.getBytes().length;
            totalSizeInBytes += sizeInBytes;
        }
        // Convert total size from bytes to KB
        return totalSizeInBytes / 1024;
    }

    protected void checkMaxPayloadSize(List<String> jsons, ContextLogger contextLogger) throws WvDbException {

        long payloadSizeKb = calculatePayloadSizeKB(jsons);
        long maxPayloadSize = WvUtils.DEFAULT_MAX_PAYLOAD_SIZE_KB;
        long warnPayloadSize = WvUtils.DEFAULT_WARN_PAYLOAD_SIZE_KB;

        ConfigurationClient configurationClient = getConfigurationClient();
        if (configurationClient != null) {
            try {
                maxPayloadSize = configurationClient.getValue("maxPayloadSizeInKb",
                        WvUtils.DEFAULT_MAX_PAYLOAD_SIZE_KB, Long.class);
                warnPayloadSize = configurationClient.getValue("warnPayloadSizeInKb",
                        WvUtils.DEFAULT_WARN_PAYLOAD_SIZE_KB, Long.class);
            } catch (Exception exception) {
                //To handle situations where non-numeric value might be provided for the configMap param.
                contextLogger.warn("Error while reading maxPayloadSizeInKb/warnPayloadSizeInKb default will be used",
                        exception);
            }
        } else {
            contextLogger.warn("Error to get configurationClient,default maxPayloadSizeInKb/warnPayloadSizeInKb used");
        }

        if (payloadSizeKb > maxPayloadSize) {
            contextLogger.error("Payload size reached the limit. Current payload size: {}Kb, "
                    + "maximum payload size: {}Kb", payloadSizeKb, maxPayloadSize);
            throw new WvDbException(WvDbException.Code.VALIDATION_ERROR, "Payload size is too large.");
        }
        if (payloadSizeKb > warnPayloadSize) {
            contextLogger.warn("Large payload. Current payload size: {}Kb, "
                    + "warnings are thrown for payloads that reach: {}Kb", payloadSizeKb, warnPayloadSize);
        }
    }

    protected Integer getMaxDeleteLimit() {
        ConfigurationClient configurationClient = getConfigurationClient();
        if (configurationClient == null) {
            getContextLogger().warn("configurationClient found null, will be using default for maxDeleteBatchSize: {}",
                    DEFAULT_DELETE_MANY_LIMIT);
            return DEFAULT_DELETE_MANY_LIMIT;
        }
        try {
            return configurationClient.getValue("maxDeleteBatchSize", DEFAULT_DELETE_MANY_LIMIT, Integer.class);
        } catch (Exception exception) {
            //To handle situations where non-numeric value might be provided for the configMap param.
            getContextLogger().warn("Error to read maxDeleteBatchSize from configMap, default to be used", exception);
            return DEFAULT_DELETE_MANY_LIMIT;
        }
    }
}
