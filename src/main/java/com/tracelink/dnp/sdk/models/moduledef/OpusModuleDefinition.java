package com.tracelink.dnp.sdk.models.moduledef;

public class OpusModuleDefinition {
    public static int DEFAULT_VERSION = 1;

    private int modelDefinitionVersion = 0;
    private HandlersInformation handlersInformation = new HandlersInformation();
    private ModuleInformation moduleInformation = new ModuleInformation();

    public OpusModuleDefinition() {
    }

    public OpusModuleDefinition(int modelDefinitionVersion) {
        this.modelDefinitionVersion = modelDefinitionVersion;
    }

    public int getModelDefinitionVersion() {
        return modelDefinitionVersion;
    }

    public void setModelDefinitionVersion(int modelDefinitionVersion) {
        this.modelDefinitionVersion = modelDefinitionVersion;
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
