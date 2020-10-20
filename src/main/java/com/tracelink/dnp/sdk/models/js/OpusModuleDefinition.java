package com.tracelink.dnp.sdk.models.js;

public class OpusModuleDefinition {

    private HandlersInformation handlersInformation = new HandlersInformation();
    private ModuleAnnotationData moduleAnnotationData = new ModuleAnnotationData();

    public OpusModuleDefinition() {
    }

    public HandlersInformation getHandlerInformation() {
        return handlersInformation;
    }

    public void setHandlerInformation(HandlersInformation handlersInformation) {
        this.handlersInformation = handlersInformation;
    }

    public OpusModuleDefinition withHandlers(HandlersInformation handlers) {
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
