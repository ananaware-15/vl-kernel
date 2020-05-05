package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.ContextUtils;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.function.Consumer;

public class DefaultContextUtils implements ContextUtils {

    private final Vertx vertx;
    private final Map<String, Object> configuration;
    private final DefaultEventHeaders eventHeaders;
    private final Clients client;
    private final ContextLogger logger;

    /**
     * Default Constructor
     * @param vertx - vertx instance
     * @param configuration - configuration
     * @param eventHeaders - event header
     * @param client - client apis
     * @param logger - context logger
     */
    public DefaultContextUtils(Vertx vertx, Map<String, Object> configuration, DefaultEventHeaders eventHeaders,
            Clients client, ContextLogger logger) {
        this.vertx = vertx;
        this.configuration = configuration;
        this.eventHeaders = eventHeaders;
        this.client = client;
        this.logger = logger;
    }

    static class ChildRunnable implements Runnable {

        private Consumer<Context> inner;
        private final Vertx vertx;
        private final Map<String, Object> configuration;
        private final DefaultEventHeaders eventHeaders;
        private final Clients client;
        private final ContextLogger baseLogger;

        public ChildRunnable(Consumer<Context> inner, Map<String, Object> configuration,
                DefaultEventHeaders eventHeaders, Clients client, ContextLogger logger, Vertx vertx) {
            this.vertx = vertx;
            this.configuration = configuration;
            this.eventHeaders = eventHeaders;
            this.client = client;
            this.baseLogger = logger;
            this.inner = inner;
        }

        @Override
        public void run() {
            ContextLogger logger = baseLogger.createChildLogger();
            eventHeaders.headerV2.setLicensePlate(logger.getLicensePlate());
            var context = DefaultContext.builder()
                    .withEventHeaders(eventHeaders.headerV2)
                    .withClients(client)
                    .withLogger(logger)
                    .withConfiguration(configuration)
                    .withVertx(vertx)
                    .build();
            inner.accept(context);
        }
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<Context> handler) {
        final var child = new ChildRunnable(handler, configuration, eventHeaders, client, logger, vertx);
        return vertx.setPeriodic(delay, id -> {
            child.run();
        });
    }

    @Override
    public long timer(long delay, Consumer<Context> handler) {
        final var child = new ChildRunnable(handler, configuration, eventHeaders, client, logger, vertx);
        return vertx.setTimer(delay, id -> {
            child.run();
        });
    }

    @Override
    public boolean cancelTimer(long id) {
        return vertx.cancelTimer(id);
    }
}
