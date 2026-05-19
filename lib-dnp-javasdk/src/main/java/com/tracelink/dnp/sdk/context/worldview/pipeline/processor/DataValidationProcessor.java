package com.tracelink.dnp.sdk.context.worldview.pipeline.processor;

import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.WriteRequestProcessorBase;
import io.reactivex.Single;

public class DataValidationProcessor extends WriteRequestProcessorBase {
    private final com.tracelink.wv.utils.pipeline.processor.DataValidationProcessor delegate =
            new com.tracelink.wv.utils.pipeline.processor.DataValidationProcessor();

    @Override
    protected Single<PipelineRequestContextPack> execute(PipelineRequestContextPack contextPack) {
        return delegate.process(contextPack)
                .map(pack -> {
                    for (PipelineRequestContext context : pack.getPipelineRequestContextList()) {
                        if (context instanceof ExtensiblePipelineContext) {
                            ((ExtensiblePipelineContext) context).markProcessorExecuted("DataValidationProcessor");
                        }
                    }
                    return pack;
                });
    }
}
