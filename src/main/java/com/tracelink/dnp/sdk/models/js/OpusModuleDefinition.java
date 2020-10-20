package com.tracelink.dnp.sdk.models.js;

public class OpusModuleDefinition {

    private HandlerInformation handlers = new HandlerInformation();
    private JsTLApplicationModuleInfo moduleAnnotationData = new JsTLApplicationModuleInfo();

    public OpusModuleDefinition() {
    }

    public HandlerInformation getHandlers() {
        return handlers;
    }

    public void setHandlers(HandlerInformation handlers) {
        this.handlers = handlers;
    }

    public OpusModuleDefinition withHandlers(HandlerInformation handlers) {
        this.handlers = handlers;
        return this;
    }

    public JsTLApplicationModuleInfo getModuleAnnotationData() {
        return moduleAnnotationData;
    }

    public void setModuleAnnotationData(JsTLApplicationModuleInfo moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
    }

    public OpusModuleDefinition withModuleAnnotationData(JsTLApplicationModuleInfo moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
        return this;
    }
}
