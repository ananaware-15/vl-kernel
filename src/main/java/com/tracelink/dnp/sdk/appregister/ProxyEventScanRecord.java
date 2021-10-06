package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.utils.parser.Json;

public class ProxyEventScanRecord implements ScanRecord {
    private final ProxyEvent proxyEvent;

    ProxyEventScanRecord(ProxyEvent proxyEvent) {
        this.proxyEvent = proxyEvent;
    }

    public ProxyEvent getProxyEvent() {
        return proxyEvent;
    }

    @Override
    public String toString() {
        return Json.encode(proxyEvent).orElse("{}");
    }
}
