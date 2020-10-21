package com.tracelink.dnp.sdk.models.js;

public class OpusModuleDefinition {

    private HandlersInformation handlersInformation = new HandlersInformation();
    private ModuleAnnotationData moduleAnnotationData = new ModuleAnnotationData();

    public OpusModuleDefinition() {
    }

    public HandlersInformation getHandlersInformation() {
        return handlersInformation;
    }

    public void setHandlersInformation(HandlersInformation handlersInformation) {
        this.handlersInformation = handlersInformation;
    }

    public OpusModuleDefinition withHandlersInformation(HandlersInformation handlers) {
        this.handlersInformation = handlers;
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
