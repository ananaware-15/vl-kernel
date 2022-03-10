package com.tracelink.dnp.sdk.appregister;

import com.google.common.collect.Lists;

import java.util.List;

public class TLAppScannerResults {
    private int modelDefinitionVersion = 0;
    private List<ScanRecord> appModules = Lists.newArrayList();
    private List<ScanRecord> eventHandlers = Lists.newArrayList();
    private List<ScanRecord> proxyHandlers = Lists.newArrayList();
    private List<ScanRecord> messageHandlers = Lists.newArrayList();
    private List<ScanRecord> conditionHandlers = Lists.newArrayList();
    private List<ScanRecord> transitionHandlers = Lists.newArrayList();
    private List<ScanRecord> errorMessageHandlers = Lists.newArrayList();

    public int getModelDefinitionVersion() {
        return modelDefinitionVersion;
    }

    public TLAppScannerResults withModelDefinitionVersion(int modelDefinitionVersion) {
        this.modelDefinitionVersion = modelDefinitionVersion;
        return this;
    }

    public List<ScanRecord> getAppModules() {
        return appModules;
    }

    public TLAppScannerResults withAppModules(List<ScanRecord> appModules) {
        this.appModules = appModules;
        return this;
    }

    public List<ScanRecord> getEventHandlers() {
        return eventHandlers;
    }

    public TLAppScannerResults withEventHandlers(List<ScanRecord> eventHandlers) {
        this.eventHandlers = eventHandlers;
        return this;
    }

    public List<ScanRecord> getProxyHandlers() {
        return proxyHandlers;
    }

    public TLAppScannerResults withProxyHandlers(List<ScanRecord> proxyHandlers) {
        this.proxyHandlers = proxyHandlers;
        return this;
    }

    public List<ScanRecord> getMessageHandlers() {
        return messageHandlers;
    }

    public TLAppScannerResults withMessageHandlers(List<ScanRecord> messageHandlers) {
        this.messageHandlers = messageHandlers;
        return this;
    }

    public List<ScanRecord> getConditionHandlers() {
        return conditionHandlers;
    }

    public TLAppScannerResults withConditionHandlers(List<ScanRecord> conditionHandlers) {
        this.conditionHandlers = conditionHandlers;
        return this;
    }

    public List<ScanRecord> getTransitionHandlers() {
        return transitionHandlers;
    }

    public TLAppScannerResults withTransitionHandlers(List<ScanRecord> transitionHandlers) {
        this.transitionHandlers = transitionHandlers;
        return this;
    }

    public List<ScanRecord> getErrorMessageHandlers() {
        return errorMessageHandlers;
    }

    public TLAppScannerResults withErrorMessageHandlers(List<ScanRecord> errorMessageHandlers) {
        this.errorMessageHandlers = errorMessageHandlers;
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder().append("ANNOTATION SCANNING RESULTS: \n");
        appendRecords(sb, "  EVENT HANDLERS FOUND: ", eventHandlers);
        appendRecords(sb, "  PROXY HANDLERS FOUND: ", proxyHandlers);
        appendRecords(sb, "  MESSAGE HANDLERS FOUND: ", messageHandlers);
        appendRecords(sb, "  ERROR MESSAGE HANDLERS FOUND: ", errorMessageHandlers);
        appendRecords(sb, "  CONDITION HANDLERS FOUND: ", conditionHandlers);
        appendRecords(sb, "  TRANSITION HANDLERS FOUND: ", transitionHandlers);
        return sb.toString();
    }

    private void appendRecords(StringBuilder sb, String prefix, List<ScanRecord> records) {
        sb.append(prefix).append("(").append(records.size()).append(") ").append(records).append("\n");
    }
}
