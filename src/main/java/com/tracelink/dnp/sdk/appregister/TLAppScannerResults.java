package com.tracelink.dnp.sdk.appregister;

import java.util.List;

public class TLAppScannerResults {
    private List<ScanRecord> appModules;
    private List<ScanRecord> eventHandlers;
    private List<ScanRecord> messageHandlers;
    private List<ScanRecord> conditionHandlers;
    private List<ScanRecord> transitionHandlers;

    TLAppScannerResults withAppModules(List<ScanRecord> appModules) {
        this.appModules = appModules;
        return this;
    }

    TLAppScannerResults withEventHandlers(List<ScanRecord> eventHandlers) {
        this.eventHandlers = eventHandlers;
        return this;
    }

    TLAppScannerResults withMessageHandlers(List<ScanRecord> messageHandlers) {
        this.messageHandlers = messageHandlers;
        return this;
    }

    TLAppScannerResults withConditionHandlers(List<ScanRecord> conditionHandlers) {
        this.conditionHandlers = conditionHandlers;
        return this;
    }

    TLAppScannerResults withTransitionHandlers(List<ScanRecord> transitionHandlers) {
        this.transitionHandlers = transitionHandlers;
        return this;
    }

    public List<ScanRecord> getAppModules() {
        return appModules;
    }

    public List<ScanRecord> getEventHandlers() {
        return eventHandlers;
    }

    public List<ScanRecord> getMessageHandlers() {
        return messageHandlers;
    }

    public List<ScanRecord> getConditionHandlers() {
        return conditionHandlers;
    }

    public List<ScanRecord> getTransitionHandlers() {
        return transitionHandlers;
    }
}
