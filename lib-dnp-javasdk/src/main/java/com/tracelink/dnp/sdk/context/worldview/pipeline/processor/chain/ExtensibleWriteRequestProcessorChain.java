package com.tracelink.dnp.sdk.context.worldview.pipeline.processor.chain;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.AccessControlProcessor;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.PostWorkflowProcessor;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.PreWorkflowProcessor;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.DeltaCalculationProcessor;
import com.tracelink.wv.utils.pipeline.processor.FactMessageProcessor;
import com.tracelink.wv.utils.pipeline.processor.Processor;
import com.tracelink.wv.utils.pipeline.processor.RuleValidationProcessor;
import com.tracelink.wv.utils.pipeline.processor.chain.ProcessorChain;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * SDK-owned write processor chain for extensible clients.
 *
 * <p>This mirrors the worldview {@code WriteRequestProcessorChain} shape, but keeps registration lazy so
 * processor instances are created only when their turn executes.</p>
 */
public class ExtensibleWriteRequestProcessorChain extends ProcessorChain<PipelineRequestContextPack> {

    private final List<Supplier<? extends Processor<PipelineRequestContextPack>>> lazyChain = new ArrayList<>();

    public ExtensibleWriteRequestProcessorChain(ContextLogger contextLogger) {
        super(contextLogger);
        // Schema-backed data validation is disabled for now
//        register(DeltaCalculationProcessor::new); // Disabling it because currently we don't have stored object
//        register(RuleValidationProcessor::new); // Disabling it as it is dependent on Delta calculation
        register(() -> new AccessControlProcessor(contextLogger));
        register(() -> new PreWorkflowProcessor(contextLogger));
//        register(FactMessageProcessor::new); // Disabling it
        register(() -> new PostWorkflowProcessor(contextLogger));
    }

    @Override
    public Single<PipelineRequestContextPack> handle(PipelineRequestContextPack pack) {
        Single<PipelineRequestContextPack> result = Single.just(pack);
        for (Supplier<? extends Processor<PipelineRequestContextPack>> supplier : lazyChain) {
            result = result.flatMap(currentPack -> {
                Processor<PipelineRequestContextPack> processor = supplier.get();
                contextLogger.debug("Extensible pipeline invoking processor {}",
                        processor.getClass().getSimpleName());
                return processor.process(currentPack);
            });
        }
        return result.doOnError(error ->
                contextLogger.error("Failed to execute extensible write request processor chain", error));
    }

    protected void register(Supplier<? extends Processor<PipelineRequestContextPack>> processorSupplier) {
        lazyChain.add(Objects.requireNonNull(processorSupplier));
    }
}
