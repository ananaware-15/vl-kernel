package com.tracelink.dnp.sdk.handlers.events.common;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.concurrent.ExecutorService;

import static java.util.Objects.isNull;

@SuppressWarnings("rawtypes")
public class DnpEventProcessorBuilder {

    private Vertx vertx;
    private ExecutorService threadPool;
    private JsonObject config;
    private String licensePlate;
    private DnpEventHandler eventHandler;
    private DnpEventHandlerRx eventHandlerRx;

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(DnpEventHandler eventHandler) {
        return new DnpEventProcessorBuilder().withEventHandler(eventHandler);
    }

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(DnpEventHandlerRx eventHandler) {
        return new DnpEventProcessorBuilder().withEventHandler(eventHandler);
    }

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler of unknown type
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(Object eventHandler) {
        if (eventHandler instanceof DnpEventHandler) {
            return forHandler((DnpEventHandler) eventHandler);
        } else if (eventHandler instanceof DnpEventHandlerRx) {
            return forHandler((DnpEventHandlerRx) eventHandler);
        } else {
            throw new IllegalArgumentException("Invalid handler type: " + eventHandler.getClass().getName());
        }
    }

    public DnpEventProcessorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public DnpEventProcessorBuilder withThreadPool(ExecutorService threadPool) {
        this.threadPool = threadPool;
        return this;
    }

    public DnpEventProcessorBuilder withModuleConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    public DnpEventProcessorBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public DnpEventProcessorBuilder withEventHandler(DnpEventHandler eventHandler) {
        this.eventHandler = eventHandler;
        return this;
    }

    public DnpEventProcessorBuilder withEventHandler(DnpEventHandlerRx eventHandlerRx) {
        this.eventHandlerRx = eventHandlerRx;
        return this;
    }

    /**
     * Build the DNP event processor.
     *
     * @return DNP event processor
     */
    public Single<DnpEventProcessor> buildNonRx() {
        return preflightCheck()
                .flatMap(x -> preflightCheckHandler())
                .flatMap(x -> buildProcessor())
                .toSingle();
    }

    /**
     * Build the DNP RX event processor.
     *
     * @return DNP event processor
     */
    public Single<DnpEventProcessorRx> buildRx() {
        return preflightCheck()
                .flatMap(x -> preflightCheckHandlerRx())
                .flatMap(x -> buildProcessorRx())
                .toSingle();
    }

    /**
     * Build either RX or non-RX event processor, depending on how configured.
     *
     * @return Event processor
     */
    public Single<? extends TLEventProcessor> build() {
        return preflightCheck()
                .flatMap(x -> isNull(eventHandler) ? buildProcessorRx() : buildProcessor())
                .toSingle();
    }

    private Try<Void> preflightCheck() {
        return Try.run(() -> {
            if (!ObjectUtils.allNotNull(vertx, threadPool, config, licensePlate)
                    || (isNull(eventHandler) && isNull(eventHandlerRx))) {

                List<String> missing = Lists.newArrayList();
                if (isNull(vertx)) {
                    missing.add("vertx");
                }
                if (isNull(threadPool)) {
                    missing.add("threadPool");
                }
                if (isNull(config)) {
                    missing.add("config");
                }
                if (isNull(licensePlate)) {
                    missing.add("licensePlate");
                }
                if (isNull(eventHandler) && isNull(eventHandlerRx)) {
                    missing.add("eventHandler/eventHandlerRx");
                }

                throw new IllegalArgumentException("Builder missing required components: " + missing);
            }
        });
    }

    private Try<Void> preflightCheckHandler() {
        return Try.run(() -> {
            if (isNull(eventHandler)) {
                throw new IllegalArgumentException("Builder missing required components: [eventHandler]");
            }
        });
    }

    private Try<Void> preflightCheckHandlerRx() {
        return Try.run(() -> {
            if (isNull(eventHandlerRx)) {
                throw new IllegalArgumentException("Builder missing required components: [eventHandlerRx]");
            }
        });
    }

    private Try<DnpEventProcessor> buildProcessor() {
        return ModuleContext.getModuleContext()
                .map(ctx -> new DnpEventProcessor(vertx, threadPool, config, licensePlate,
                        ctx.getPrefix(), eventHandler));
    }

    private Try<DnpEventProcessorRx> buildProcessorRx() {
        return ModuleContext.getModuleContext()
                .map(ctx -> new DnpEventProcessorRx(vertx, threadPool, config, licensePlate,
                        ctx.getPrefix(), eventHandlerRx));
    }
}
