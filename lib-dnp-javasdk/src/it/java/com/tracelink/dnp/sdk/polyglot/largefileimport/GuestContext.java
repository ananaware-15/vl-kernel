package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.polyglot.DnpGuestContext;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import org.graalvm.polyglot.HostAccess;

@PolyglotHostObject
public class GuestContext implements DnpGuestContext {
    private final ContextLogger LOGGER;

    GuestContext(ContextLogger LOGGER) {
        this.LOGGER = LOGGER;
    }

    @Override
    public DnpGuestContext initialize(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        return this;
    }

    @Override
    public ConfigurationClient config() {
        return null;
    }

    @Override
    @HostAccess.Export
    public ContextLogger log() {
        return LOGGER;
    }

    @HostAccess.Export
    public void log(String message) {
        LOGGER.info(message);
    }
}
