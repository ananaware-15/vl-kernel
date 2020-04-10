package com.tracelink.dnp.sdk.handlers.events;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

@SuppressWarnings("rawtypes")
public class DnpEventProcessorBuilder {

    private Vertx vertx;
    private ExecutorService threadPool;
    private JsonObject config;
    private String licensePlate;
    private DnpEventHandler eventHandler;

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

    /**
     * Build the DNP event processor.
     *
     * @return DNP event processor
     */
    public Single<DnpEventProcessor> build() {
        return preflightCheck()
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

    private Try<DnpEventProcessor> buildProcessor() {
        return ModuleContext.getModuleContext()
                .map(ctx -> new DnpEventProcessor<>(vertx, threadPool, config, licensePlate,
                        ctx.getPrefix(), eventHandler));
    }
}
