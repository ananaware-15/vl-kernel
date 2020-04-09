package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;

public class DefaultDnpContext implements DnpContext {

    private DefaultDnpContext() {
    }

    @Override
    public TransportClient transport() {
        return null;
    }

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
    public WorldviewClient worldview() {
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

    public static DefaultDnpContextBuilder builder() {
        return new DefaultDnpContextBuilder();
    }

    // TODO
    public static final class DefaultDnpContextBuilder {

        private DefaultDnpContextBuilder() {
        }

        public DefaultDnpContext build() {
            return new DefaultDnpContext();
        }
    }
}
