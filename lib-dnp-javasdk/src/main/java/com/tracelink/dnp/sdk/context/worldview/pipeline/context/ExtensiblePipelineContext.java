package com.tracelink.dnp.sdk.context.worldview.pipeline.context;

import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;

import java.util.ArrayList;
import java.util.List;

/**
 * Extensible pipeline context that reuses the shared worldview pipeline context and adds
 * request-specific state needed by SDK-owned processors.
 */
public class ExtensiblePipelineContext extends PipelineRequestContext {

    private WriteContext writeContext;
    private boolean update;
    private final List<String> executedProcessors = new ArrayList<>();
    private CustomPersister persister;

    public WriteContext getWriteContext() {
        return writeContext;
    }

    public void setWriteContext(WriteContext writeContext) {
        this.writeContext = writeContext;
    }

    public boolean isUpdate() {
        return update;
    }

    public void setUpdate(boolean update) {
        this.update = update;
    }

    public List<String> getExecutedProcessors() {
        return executedProcessors;
    }

    public void markProcessorExecuted(String processorName) {
        executedProcessors.add(processorName);
    }

    public CustomPersister getPersister() {
        return persister;
    }

    public void setPersister(CustomPersister persister) {
        this.persister = persister;
    }
}
