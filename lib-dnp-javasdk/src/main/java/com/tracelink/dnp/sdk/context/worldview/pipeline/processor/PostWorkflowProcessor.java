package com.tracelink.dnp.sdk.context.worldview.pipeline.processor;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.WriteRequestProcessorBase;
import io.reactivex.Single;

public class PostWorkflowProcessor extends WriteRequestProcessorBase {

    private final ContextLogger contextLogger;

    public PostWorkflowProcessor(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
    }

    @Override
    protected Single<PipelineRequestContextPack> execute(PipelineRequestContextPack pack) {
        return Single.fromCallable(() -> {
            for (PipelineRequestContext context : pack.getPipelineRequestContextList()) {
                if (context instanceof ExtensiblePipelineContext) {
                    ((ExtensiblePipelineContext) context).markProcessorExecuted("PostWorkflowProcessor");
                }
            }
            contextLogger.debug("Executed extensible dummy processor PostWorkflowProcessor");
            return pack;
        });
    }
}
