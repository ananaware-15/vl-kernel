package com.tracelink.dnp.sdk.appregister;

import java.util.List;

public class TLAppScannerResults {
    private List<ScanRecord> appModules;
    private List<ScanRecord> eventHandlers;
    private List<ScanRecord> proxyHandlers;
    private List<ScanRecord> messageHandlers;
    private List<ScanRecord> conditionHandlers;
    private List<ScanRecord> transitionHandlers;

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

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder().append("ANNOTATION SCANNING RESULTS: \n");
        appendRecords(sb, "  EVENT HANDLERS FOUND: ", eventHandlers);
        appendRecords(sb, "  PROXY HANDLERS FOUND: ", proxyHandlers);
        appendRecords(sb, "  MESSAGE HANDLERS FOUND: ", messageHandlers);
        appendRecords(sb, "  CONDITION HANDLERS FOUND: ", conditionHandlers);
        appendRecords(sb, "  TRANSITION HANDLERS FOUND: ", transitionHandlers);
        return sb.toString();
    }

    private void appendRecords(StringBuilder sb, String prefix, List<ScanRecord> records) {
        sb.append(prefix).append("(").append(records.size()).append(") ").append(records).append("\n");
    }
}
