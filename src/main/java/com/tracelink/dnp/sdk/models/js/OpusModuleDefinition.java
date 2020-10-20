package com.tracelink.dnp.sdk.models.js;

public class OpusModuleDefinition {

    private HandlerInformation handlerInformation = new HandlerInformation();
    private ModuleAnnotationData moduleAnnotationData = new ModuleAnnotationData();

    public OpusModuleDefinition() {
    }

    public HandlerInformation getHandlerInformation() {
        return handlerInformation;
    }

    public void setHandlerInformation(HandlerInformation handlerInformation) {
        this.handlerInformation = handlerInformation;
    }

    public OpusModuleDefinition withHandlers(HandlerInformation handlers) {
        this.handlerInformation = handlers;
        return this;
    }

    public ModuleAnnotationData getModuleAnnotationData() {
        return moduleAnnotationData;
    }

    public void setModuleAnnotationData(ModuleAnnotationData moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
    }

    public OpusModuleDefinition withModuleAnnotationData(ModuleAnnotationData moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
        return this;
    }
}
