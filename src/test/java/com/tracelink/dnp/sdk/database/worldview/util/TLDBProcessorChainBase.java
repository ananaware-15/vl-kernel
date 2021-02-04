package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.reactivex.Single;
import org.apache.commons.collections4.map.HashedMap;

import java.util.List;
import java.util.Map;

public class TLDBProcessorChainBase extends TLDBClientImpl {

    public TLDBProcessorChainBase(TLDBDelegator dbRx) {
        super(dbRx);
    }

    @Override
    public String getAppName() {
        return "TLDBProcessChainTest";
    }

    @Override
    public Single<PipelineRequestContextPack> requestProcessorChain(Map<FactGenerator.Action, List<String>> dataMap,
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

    @Override
    public Single<PipelineRequestContextPack> publishFactMessage(
            PipelineRequestContextPack pipelineRequestContextPack,
            MessageClient messageClient) {
        return tldbMetricRegistry.getTimer(TLDBMetricRegistry.TLDBMetricsEnum.TOTAL_PUBLISH_FACT_MESSAGE_TIME).get()
                .record(() -> Single.just(pipelineRequestContextPack)
                        .flatMap(pack -> {
                            for (PipelineRequestContext context : pack.getPipelineRequestContextList()) {
                                // do nothing
                            }
                            return Single.just(pack);
                        }));
    }
}
