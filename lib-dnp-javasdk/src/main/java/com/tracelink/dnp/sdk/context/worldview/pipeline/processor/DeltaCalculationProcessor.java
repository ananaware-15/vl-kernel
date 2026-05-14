package com.tracelink.dnp.sdk.context.worldview.pipeline.processor;

import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.WriteRequestProcessorBase;
import io.reactivex.Single;

public class DeltaCalculationProcessor extends WriteRequestProcessorBase {

    @Override
    protected Single<PipelineRequestContextPack> execute(PipelineRequestContextPack contextPack) {
        return Single.fromCallable(() -> {
            for (PipelineRequestContext context : contextPack.getPipelineRequestContextList()) {
                if (context instanceof ExtensiblePipelineContext) {
                    ((ExtensiblePipelineContext) context).markProcessorExecuted("DeltaCalculationProcessor");
                }
            }
            contextPack.getContextLogger().debug("Executed extensible processor DeltaCalculationProcessor");
            return contextPack;
        });
    }
}
