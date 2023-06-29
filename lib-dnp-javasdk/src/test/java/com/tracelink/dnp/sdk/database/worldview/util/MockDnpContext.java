package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;

public class MockDnpContext implements DnpContext {

    @Override
    public ConfigurationClient configuration() {
        return null;
    }

    @Override
    public PolicyClient policy() {
        return null;
    }

    @Override
    public TimerClient timer() {
        return null;
    }

    @Override
    public TransportClient transport() {
        return null;
    }

    @Override
    public InstanceCacheClient instanceCache() {
        return null;
    }

    @Override
    public WorldviewClient worldview() {
        return null;
    }

    @Override
    public SecretClient secret() {
        return null;
    }

    @Override
    public MetricClient metric() {
        return null;
    }

    @Override
    public TranslateClient translate() { return null;}

    @Override
    public SolutionClient solution() {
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
    public SynchronizationClient synchronization() {
        return null;
    }

    @Override
    public DnpContext createChildContext() {
        return null;
    }

    @Override
    public DnpContext createChildContext(String childName) {
        return null;
    }
}
