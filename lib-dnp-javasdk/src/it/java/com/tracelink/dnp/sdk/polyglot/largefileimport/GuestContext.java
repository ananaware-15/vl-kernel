package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.polyglot.DnpGuestContext;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;

@PolyglotHostObject
public class GuestContext implements DnpGuestContext {
    private final ContextLogger LOGGER;

    GuestContext(ContextLogger LOGGER) {
        this.LOGGER = LOGGER;
    }

    @Override
    public Single<ReferenceCountedEnvelope<? extends PolyglotContext>> initialize(
            ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        return Single.just(contextRef);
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
