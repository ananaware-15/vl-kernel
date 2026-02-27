package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.diag.DiagnosticClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;

public class MockDnpContextRx implements DnpContextRx {

    @Override
    public ConfigurationClient configuration() {
        return null;
    }

    @Override
    public DiagnosticClient diag() {
        return null;
    }

    @Override
    public PolicyClientRx policy() {
        return null;
    }

    @Override
    public TimerClientRx timer() {
        return null;
    }

    @Override
    public TransportClientRx transport() {
        return null;
    }

    @Override
    public InstanceCacheClient instanceCache() {
        return null;
    }

    @Override
    public WorldviewClientRx worldview() {
        return null;
    }

    @Override
    public SecretClientRx secret() {
        return null;
    }

    @Override
    public MetricClient metric() {
        return null;
    }

    @Override
    public SolutionClient solution() {
        return null;
    }

    @Override
    public JavaScriptClientRx javaScript() {
        return null;
    }

    @Override
    public TranslateClient translate() {
        return null;
    }

    @Override
    public ContextLogger log() {
        return null;
    }

    @Override
    public Headers headers() {
        return null;
    }

    @Override
    public SynchronizationClientRx synchronization() {
        return null;
    }

    @Override
    public ObserveClient observe() {
        return null;
    }

    @Override
    public DnpContextRx createChildContext() {
        return null;
    }

    @Override
    public DnpContextRx createChildContext(String childName) {
        return null;
    }
}
