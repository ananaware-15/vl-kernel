package com.tracelink.dnp.sdk.handlers.events;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

@SuppressWarnings("rawtypes")
public class DnpEventProcessorBuilder<T extends TLObject, V extends TLObject> {

    private Vertx vertx;
    private ExecutorService threadPool;
    private JsonObject config;
    private String licensePlate;
    private DnpEventHandler<T, V> eventHandler;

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

    public DnpEventProcessorBuilder withEventHandler(DnpEventHandler<T, V> eventHandler) {
        this.eventHandler = eventHandler;
        return this;
    }

    /**
     * Build the DNP event processor.
     *
     * @return DNP event processor
     */
    public Single<DnpEventProcessor<T, V>> build() {
        return preflightCheck()
                .flatMap(x -> buildContext())
                .flatMap(eventHandler::preRegister)
                .flatMap(x -> buildProcessor())
                .toSingle();
    }

    private Try<Void> preflightCheck() {
        return Try.run(() -> {
            if (!ObjectUtils.allNotNull(vertx, threadPool, config, licensePlate, eventHandler)) {
                List<String> missing = Lists.newArrayList();
                if (Objects.isNull(vertx)) {
                    missing.add("vertx");
                }
                if (Objects.isNull(threadPool)) {
                    missing.add("threadPool");
                }
                if (Objects.isNull(config)) {
                    missing.add("config");
                }
                if (Objects.isNull(licensePlate)) {
                    missing.add("licensePlate");
                }
                if (Objects.isNull(eventHandler)) {
                    missing.add("eventHandler");
                }

                throw new IllegalArgumentException("Builder missing required components: " + missing);
            }
        });
    }

    private Try<DnpContext> buildContext() {
        return Try.of(() -> {
            ContextLogger logger = Utils.createLogger(vertx, "default", "preRegister",
                    eventHandler.getClass().getSimpleName(), eventHandler.getClass(), licensePlate);

            return DnpContextImpl.builder().withEventHeaders(null).withLogger(logger)
                    .withConfig(config).withVertx(vertx).build();
        });
    }

    private Try<DnpEventProcessor<T, V>> buildProcessor() {
        return ModuleContext.getModuleContext()
                .map(ctx -> new DnpEventProcessor<>(vertx, threadPool, config, licensePlate,
                        ctx.getPrefix(), eventHandler));
    }
}
