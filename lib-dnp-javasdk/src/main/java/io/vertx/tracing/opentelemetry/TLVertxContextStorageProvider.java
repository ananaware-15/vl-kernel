package io.vertx.tracing.opentelemetry;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextStorage;
import io.opentelemetry.context.ContextStorageProvider;
import io.opentelemetry.context.Scope;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;

public class TLVertxContextStorageProvider implements ContextStorageProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(TLVertxContextStorageProvider.class);

    protected static final Object ACTIVE_CONTEXT = new Object(); // note: this is a key, not an actual value

    @Override
    public ContextStorage get() {
        return VertxContextStorageProvider.VertxContextStorage.INSTANCE;
    }

    enum TLVertxContextStorage implements ContextStorage {
        INSTANCE;

        @Override
        public Scope attach(Context toAttach) {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Attaching OTel context to Vert.x context...");
            }
            ContextInternal current = ContextInternal.current();
            if (current == null) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Current Vert.x context is null, storing new context in local thread...");
                }
                return ContextStorage.defaultStorage().attach(toAttach);
            }
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Vert.x context exists, attaching OTel context...");
            }
            return attach(current, toAttach);
        }

        public Scope attach(io.vertx.core.Context vertxCtx, Context toAttach) {
            Context current = vertxCtx.getLocal(ACTIVE_CONTEXT);

            if (current == toAttach) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Current OTel context attached to Vert.x context is same as new OTel context.");
                }
                return Scope.noop();
            }

            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Attaching OTel context to Vert.x context...");
            }
            vertxCtx.putLocal(ACTIVE_CONTEXT, toAttach);

            if (current == null) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Current OTel context is null, returning removeLocal for closeable.");
                }
                return () -> vertxCtx.removeLocal(ACTIVE_CONTEXT);
            }
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Current OTel context is not null, returning putLocal for closeable.");
            }
            return () -> vertxCtx.putLocal(ACTIVE_CONTEXT, current);
        }

        @Override
        public Context current() {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Getting current OTel context...");
            }
            ContextInternal vertxCtx = ContextInternal.current();
            if (vertxCtx == null) {
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("Vert.x context is null, getting OTel context from default storage...");
                }
                return ContextStorage.defaultStorage().current();
            }
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Vert.x context is not null, retrieving OTel context...");
            }
            return vertxCtx.getLocal(ACTIVE_CONTEXT);
        }
    }
}
