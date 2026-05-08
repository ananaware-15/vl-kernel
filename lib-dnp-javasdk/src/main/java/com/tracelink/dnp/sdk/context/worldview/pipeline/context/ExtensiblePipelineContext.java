package com.tracelink.dnp.sdk.context.worldview.pipeline.context;

import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;

import java.util.ArrayList;
import java.util.List;

/**
 * Extensible pipeline context that reuses the shared worldview pipeline context and adds
 * request-specific state needed by SDK-owned processors.
 */
public class ExtensiblePipelineContext extends PipelineRequestContext {

    private String rawPayload;
    private String fullKey;
    private JsonObject requestObject;
    private JsonObject storedObject;
    private WriteContext writeContext;
    private boolean update;
    private TLCustomizationCache.Customization customization;
    private TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo;
    private final List<String> executedProcessors = new ArrayList<>();

    public String getRawPayload() {
        return rawPayload;
    }

    public void setRawPayload(String rawPayload) {
        this.rawPayload = rawPayload;
    }

    public String getFullKey() {
        return fullKey;
    }

    public void setFullKey(String fullKey) {
        this.fullKey = fullKey;
    }

    public JsonObject getRequestObject() {
        return requestObject;
    }

    public void setRequestObject(JsonObject requestObject) {
        this.requestObject = requestObject;
    }

    public JsonObject getStoredObject() {
        return storedObject;
    }

    public void setStoredObject(JsonObject storedObject) {
        this.storedObject = storedObject;
    }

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

    public TLCustomizationCache.Customization getCustomization() {
        return customization;
    }

    public void setCustomization(TLCustomizationCache.Customization customization) {
        this.customization = customization;
    }

    public TLROTSchemaInfoCache.ROTSchemaInfo getRotSchemaInfo() {
        return rotSchemaInfo;
    }

    public void setRotSchemaInfo(TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo) {
        this.rotSchemaInfo = rotSchemaInfo;
    }

    public List<String> getExecutedProcessors() {
        return executedProcessors;
    }

    public void markProcessorExecuted(String processorName) {
        executedProcessors.add(processorName);
    }
}
