package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.ProxyEvent;

public class ProxyEventScanRecord implements ScanRecord {

    private final ProxyEvent proxyEvent;

    ProxyEventScanRecord(ProxyEvent proxyEvent) {
        this.proxyEvent = proxyEvent;
    }

    public ProxyEvent getProxyEvent() {
        return proxyEvent;
    }
}
