package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.rx.ReadResultEntryCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.reactivex.Single;
import org.apache.commons.collections4.map.HashedMap;

import java.util.List;
import java.util.Map;

public class TLDBProcessorChainRxBase extends TLDBClientRxImpl {

    public TLDBProcessorChainRxBase(TLDBDelegator dbRx) {
        super(dbRx);
    }

    @Override
    public String getAppName() {
        return "TLDBProcessChainTest";
    }

    @Override
    public Single<PipelineRequestContextPack> requestProcessorChain(
            Map<FactGenerator.Action, List<String>> dataMap,
            TLDBDelegator.WriteContextPack packContext, TLDBDelegator dbRx,
            Map<String, String> primaryKeyContextualOwnerIdMap, Map<String,String> idToOperationMap) {

        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> contextualOwnerIdForCreateActions(ctx,
                        dataMap.getOrDefault(FactGenerator.Action.CREATE, null),
                        primaryKeyContextualOwnerIdMap, packContext))
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx, primaryKeyContextualOwnerIdMap,idToOperationMap, null))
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

    @Override
    public Single<PipelineRequestContextPack> requestProcessorChain(
            Map<FactGenerator.Action, List<String>> dataMap,
            TLDBDelegator.WriteContextPack packContext, TLDBDelegator dbRx,
            Map<String, String> primaryKeyContextualOwnerIdMap, Map<String,String> idToOperationMap,
            ReadResultEntryCache readResultEntryCache) {

        Map<String, List<PipelineRequestContext>> contextMap = new HashedMap<>();
        Map<String, PipelineRequestContext> primaryKeyMap = new HashedMap<>();
        ContextLogger contextLogger = packContext.getWriteContext().getContextLogger();

        return prepareToGetCustomization(dataMap, contextMap, primaryKeyMap, packContext)
                .flatMap(ctx -> contextualOwnerIdForCreateActions(ctx,
                        dataMap.getOrDefault(FactGenerator.Action.CREATE, null),
                        primaryKeyContextualOwnerIdMap, packContext))
                .flatMap(ctx -> getStoredDataFromDB(contextLogger, primaryKeyMap, ctx, dbRx, primaryKeyContextualOwnerIdMap,idToOperationMap, readResultEntryCache))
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

    @Override
    public Single<PipelineRequestContextPack> publishFactMessage(
            PipelineRequestContextPack pipelineRequestContextPack) {
        return super.publishFactMessage(pipelineRequestContextPack);
    }
}
