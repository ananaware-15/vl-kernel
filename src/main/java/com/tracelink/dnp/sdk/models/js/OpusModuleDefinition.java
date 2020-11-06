package com.tracelink.dnp.sdk.models.js;

public class OpusModuleDefinition {

    private HandlersInformation handlersInformation = new HandlersInformation();
    private ModuleInformation moduleInformation = new ModuleInformation();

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

    public ModuleInformation getModuleInformation() {
        return moduleInformation;
    }

    public void setModuleInformation(ModuleInformation moduleInformation) {
        this.moduleInformation = moduleInformation;
    }

    public OpusModuleDefinition withModuleInformation(ModuleInformation moduleInformation) {
        this.moduleInformation = moduleInformation;
        return this;
    }
}
