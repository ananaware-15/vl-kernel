package com.tracelink.dnp.sdk.context.worldview.pipeline.context;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DataMeshFactCapturesObjectId;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DatameshPipelineManagerDataMeshFactV6;
import com.tracelink.wv.utils.common.schema.BaseSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.rule.RuleValidatorManager;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Extensible pipeline context that reuses the shared worldview pipeline context and adds
 * request-specific state needed by SDK-owned processors.
 */
public class ExtensiblePipelineContext extends PipelineRequestContext {

    private WriteContext writeContext;
    private boolean update;
    private final List<String> executedProcessors = new ArrayList<>();
    private CustomPersister persister;
    private DnpHeaderData dnpHeaderData;
    private WvAccessControls wvAccessControls;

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

    public DnpHeaderData getDnpHeaderData() {
        return dnpHeaderData;
    }

    public void setDnpHeaderData(DnpHeaderData dnpHeaderData) {
        this.dnpHeaderData = dnpHeaderData;
    }

    public WvAccessControls getWvAccessControls() {
        return wvAccessControls;
    }

    public void setWvAccessControls(WvAccessControls wvAccessControls) {
        this.wvAccessControls = wvAccessControls;
    }

    public static Builder extensibleBuilder() {
        return new Builder();
    }

    public static class Builder {
        private final PipelineRequestContext.Builder delegate = PipelineRequestContext.builder();
        private WriteContext writeContext;
        private boolean update;
        private CustomPersister persister;
        private DnpHeaderData dnpHeaderData;
        private WvAccessControls wvAccessControls;

        public ExtensiblePipelineContext build() {
            PipelineRequestContext base = delegate.build();
            ExtensiblePipelineContext context = new ExtensiblePipelineContext();
            context.setDataModel(base.getDataModel());
            context.setDelta(base.getDelta());
            context.setDeltaNode(base.getDeltaNode());
            context.setRuleValidatorManager(base.getRuleValidatorManager());
            context.setObjectFromRequest(base.getObjectFromRequest());
            context.setObjectFromStore(base.getObjectFromStore());
            context.setPayloadFromRequest(base.getPayloadFromRequest());
            context.setPayloadFromStore(base.getPayloadFromStore());
            context.setOnBehalfOfApplication(base.getOnBehalfOfApplication());
            context.setObjectSchemaName(base.getObjectSchemaName());
            context.setObjectSchemaVersion(base.getObjectSchemaVersion());
            context.setObjectId(base.getObjectId());
            context.setAction(base.getAction());
            context.setReasonForChange(base.getReasonForChange());
            context.setIsAudited(base.getIsAudited());
            context.setAttributeVsDataMeshFlagMap(base.getAttributeVsDataMeshFlagMap());
            context.setDataMeshFactMessage(base.getDataMeshFactMessage());
            context.setSubType(base.getSubType());
            context.setSolutionId(base.getSolutionId());
            context.setDataMeshFactCapturesObjectId(base.getDataMeshFactCapturesObjectId());
            context.setSemanticSearchEnabled(base.getSemanticSearchEnabled());
            context.setSchema(base.getSchema());
            context.setSchemaManager(base.getSchemaManager());
            context.setContextualOwnerId(base.getContextualOwnerId());
            context.setTlId(base.getTlId());
            context.setIsPrimaryObject(base.getIsPrimaryObject());
            context.setWriteContext(writeContext);
            context.setUpdate(update);
            context.setPersister(persister);
            context.setDnpHeaderData(dnpHeaderData);
            context.setWvAccessControls(wvAccessControls);
            return context;
        }

        public Builder setDataModel(JsonNode dataModel) {
            delegate.setDataModel(dataModel);
            return this;
        }

        public Builder setDeltaNode(JsonNode deltaNode) {
            delegate.setDeltaNode(deltaNode);
            return this;
        }

        public Builder setRuleValidatorManager(RuleValidatorManager ruleValidatorManager) {
            delegate.setRuleValidatorManager(ruleValidatorManager);
            return this;
        }

        public Builder setDelta(Map<String, Pair<String, String>> delta) {
            delegate.setDelta(delta);
            return this;
        }

        public Builder setObjectFromRequest(JsonNode objectFromRequest) {
            delegate.setObjectFromRequest(objectFromRequest);
            return this;
        }

        public Builder setObjectFromStore(JsonNode objectFromStore) {
            delegate.setObjectFromStore(objectFromStore);
            return this;
        }

        public Builder setPayloadFromRequest(JsonNode payloadFromRequest) {
            delegate.setPayloadFromRequest(payloadFromRequest);
            return this;
        }

        public Builder setPayloadFromStore(JsonNode payloadFromStore) {
            delegate.setPayloadFromStore(payloadFromStore);
            return this;
        }

        public Builder setOnBehalfOfApplication(String onBehalfOfApplication) {
            delegate.setOnBehalfOfApplication(onBehalfOfApplication);
            return this;
        }

        public Builder setObjectSchemaName(String objectSchemaName) {
            delegate.setObjectSchemaName(objectSchemaName);
            return this;
        }

        public Builder setObjectSchemaVersion(int objectSchemaVersion) {
            delegate.setObjectSchemaVersion(objectSchemaVersion);
            return this;
        }

        public Builder setReasonForChange(String reasonForChange) {
            delegate.setReasonForChange(reasonForChange);
            return this;
        }

        public Builder setIsAudited(Boolean isAudited) {
            delegate.setIsAudited(isAudited);
            return this;
        }

        public Builder setObjectId(String objectId) {
            delegate.setObjectId(objectId);
            return this;
        }

        public Builder setAction(FactGenerator.Action action) {
            delegate.setAction(action);
            return this;
        }

        public Builder setDataMeshFactMessage(DatameshPipelineManagerDataMeshFactV6 dataMeshFactMessage) {
            delegate.setDataMeshFactMessage(dataMeshFactMessage);
            return this;
        }

        public Builder setAttributeMap(Map<String, Boolean> attributeMap) {
            delegate.setAttributeMap(attributeMap);
            return this;
        }

        public Builder setIsLargeObject(Boolean isLargeObject) {
            delegate.setIsLargeObject(isLargeObject);
            return this;
        }

        public Builder setSubType(String subType) {
            delegate.setSubType(subType);
            return this;
        }

        public Builder setSolutionId(String solutionId) {
            delegate.setSolutionId(solutionId);
            return this;
        }

        public Builder setDataMeshFactCapturesObjectId(DataMeshFactCapturesObjectId capturesObjectId) {
            delegate.setDataMeshFactCapturesObjectId(capturesObjectId);
            return this;
        }

        public Builder setIsSemanticSearchEnabled(Boolean isSemanticSearchEnabled) {
            delegate.setIsSemanticSearchEnabled(isSemanticSearchEnabled);
            return this;
        }

        public Builder setWriteContext(WriteContext writeContext) {
            this.writeContext = writeContext;
            return this;
        }

        public Builder setUpdate(boolean update) {
            this.update = update;
            return this;
        }

        public Builder setPersister(CustomPersister persister) {
            this.persister = persister;
            return this;
        }

        public Builder setDnpHeaderData(DnpHeaderData dnpHeaderData) {
            this.dnpHeaderData = dnpHeaderData;
            return this;
        }

        public Builder setWvAccessControls(WvAccessControls wvAccessControls) {
            this.wvAccessControls = wvAccessControls;
            return this;
        }

        public Builder setSchema(Schema schema) {
            delegate.setSchema(schema);
            return this;
        }

        public Builder setSchemaManager(BaseSchemaManager schemaManager) {
            delegate.setSchemaManager(schemaManager);
            return this;
        }

        public Builder setContextualOwnerId(String contextualOwnerId) {
            delegate.setContextualOwnerId(contextualOwnerId);
            return this;
        }

        public Builder setTlId(String tlId) {
            delegate.setTlId(tlId);
            return this;
        }

        public Builder setIsPrimaryObject(boolean isPrimaryObject) {
            delegate.setIsPrimaryObject(isPrimaryObject);
            return this;
        }
    }

}
