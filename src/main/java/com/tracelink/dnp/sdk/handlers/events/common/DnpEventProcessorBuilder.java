package com.tracelink.dnp.sdk.handlers.events.common;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.js.DnpEventProcessorJs;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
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
    private DnpJsYml.JsHandlerInfo jsHandlerInfo;
    private GraalContextPool jsContextPool;
    private ModuleContext moduleContext;
    private VaultKeyLoader vaultKeyLoader;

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

    public DnpEventProcessorBuilder withJsHandlerInfo(DnpJsYml.JsHandlerInfo jsHandlerInfo) {
        this.jsHandlerInfo = jsHandlerInfo;
        return this;
    }

    public DnpEventProcessorBuilder withJsContextPool(GraalContextPool jsContextPool) {
        this.jsContextPool = jsContextPool;
        return this;
    }

    public DnpEventProcessorBuilder withVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        return this;
    }

    public DnpEventProcessorBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    /**
     * Build the DNP event processor.
     *
     * @param prefix - Module prefex
     * @return DNP event processor
     */
    public Single<DnpEventProcessor> buildNonRx(String prefix) {
        return preflightCheck()
                .flatMap(x -> preflightCheckHandler())
                .flatMap(x -> buildProcessor(prefix))
                .toSingle();
    }

    /**
     * Build the DNP RX event processor.
     *
     * @param prefix - Module prefex
     * @return DNP event processor
     */
    public Single<DnpEventProcessorRx> buildRx(String prefix) {
        return preflightCheck()
                .flatMap(x -> preflightCheckHandlerRx())
                .flatMap(x -> buildProcessorRx(prefix))
                .toSingle();
    }

    /**
     * Build the DNP JS event processor.
     *
     * @param prefix - Module prefex
     * @return DNP event processor
     */
    public Single<DnpEventProcessorJs> buildJs(String prefix) {
        return preflightCheck()
                .flatMap(x -> preflightCheckHandlerJs())
                .flatMap(x -> buildProcessorJs(prefix))
                .toSingle();
    }

    /**
     * Build either RX or non-RX event processor, depending on how configured.
     *
     * @param prefix - Module prefex
     * @return Event processor
     */
    public Single<? extends TLEventProcessor> build(String prefix) {
        return preflightCheck()
                .flatMap(x -> isNull(eventHandler) ? buildProcessorRx(prefix) : buildProcessor(prefix))
                .toSingle();
    }

    private Try<Void> preflightCheck() {
        return Try.run(() -> {
            if (!ObjectUtils.allNotNull(vertx, threadPool, config, licensePlate, moduleContext, vaultKeyLoader)
                    || (isNull(eventHandler) && isNull(eventHandlerRx) && isNull(jsHandlerInfo))) {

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
                if (isNull(eventHandler) && isNull(eventHandlerRx) && isNull(jsHandlerInfo)) {
                    missing.add("eventHandler/eventHandlerRx/jsHandlerInfo");
                }
                if (isNull(vaultKeyLoader)) {
                    missing.add("vaultKeyLoader");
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

    private Try<Void> preflightCheckHandlerJs() {
        return Try.run(() -> {
            if (isNull(jsHandlerInfo)) {
                throw new IllegalArgumentException("Builder missing required components: [jsHandlerInfo]");
            }
            if (isNull(jsContextPool)) {
                throw new IllegalArgumentException("Builder missing required components: [jsContextPool]");
            }
        });
    }

    private Try<DnpEventProcessor> buildProcessor(String prefix) {
        return Try.of(() -> new DnpEventProcessor(vertx, threadPool, config, licensePlate, prefix,
                moduleContext, vaultKeyLoader, eventHandler));
    }

    private Try<DnpEventProcessorRx> buildProcessorRx(String prefix) {
        return Try.of(() -> new DnpEventProcessorRx(vertx, threadPool, config, licensePlate, prefix,
                moduleContext, vaultKeyLoader, eventHandlerRx));
    }

    private Try<DnpEventProcessorJs> buildProcessorJs(String prefix) {
        return Try.of(() -> new DnpEventProcessorJs<JsTLObject, JsTLObject>(
                vertx, threadPool, config, licensePlate, prefix, vaultKeyLoader,
                moduleContext, jsHandlerInfo, jsContextPool));
    }
}
