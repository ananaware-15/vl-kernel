package com.tracelink.dnp.sdk.events;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.utils.TLLogger;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

public class TLEventProcessorBuilder {

    Vertx vertx;
    EventHandlerData eventHandlerData;
    TLEventHandler eventHandler;
    TLEventHandlerReactive eventHandlerReactive;
    ExecutorService threadPool;
    Map<String, Object> moduleConfiguration;
    String licensePlate;

    TLEventProcessorBuilder() {
    }

    public TLEventProcessorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public TLEventProcessorBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public TLEventProcessorBuilder withEventHandlerData(EventHandlerData eventHandlerData) {
        this.eventHandlerData = eventHandlerData;
        return this;
    }

    public TLEventProcessorBuilder withEventHandler(TLEventHandler eventHandler) {
        this.eventHandler = eventHandler;
        return this;
    }

    public TLEventProcessorBuilder withEventHandler(TLEventHandlerReactive eventHandlerReactive) {
        this.eventHandlerReactive = eventHandlerReactive;
        return this;
    }

    public TLEventProcessorBuilder withThreadPool(ExecutorService threadPool) {
        this.threadPool = threadPool;
        return this;
    }

    public TLEventProcessorBuilder withModuleConfigMap(Map<String, Object> configMap) {
        this.moduleConfiguration = configMap;
        return this;
    }

    /**
     * Builds the event processor.
     * @return A Try with the TLEventProcessor if the build succeeds.
     */
    public Single<TLEventProcessor> build() {
        return tryBuild()
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private Try<TLEventProcessor> tryBuild() {
        if (vertx == null) {
            return Try.failure(new IllegalArgumentException("Cannot start without reference to vertx"));
        }

        if (threadPool == null) {
            return Try.failure(new IllegalArgumentException("Cannot start without reference to thread pool"));
        }

        if (moduleConfiguration == null) {
            moduleConfiguration = Maps.newHashMap();
        }

        if (!checkOneAndOnlyOneNotNull(eventHandlerData, eventHandler, eventHandlerReactive)) {
            return Try.failure(new IllegalArgumentException("Can only define handler in one way!"));
        }

        var tlEventProcessor = new TLEventProcessor<>(vertx, threadPool, moduleConfiguration, licensePlate);

        if (eventHandlerData != null) {
            return Try.of(() -> initProcessorFromEventHandlerData(tlEventProcessor));
        }

        if (eventHandler != null) {
            return Try.of(() -> initProcessorFromEventHandler(tlEventProcessor));
        }

        if (eventHandlerReactive != null) {
            return Try.of(() -> initProcessorFromEventHandlerReactive(tlEventProcessor));
        }

        return Try.failure(new IllegalArgumentException("Failed to construct processor"));
    }

    private boolean checkOneAndOnlyOneNotNull(Object... args) {
        return Lists.newArrayList(args)
                .stream()
                .filter(Objects::nonNull)
                .count() == 1;
    }

    @SuppressWarnings("unchecked")
    private TLEventProcessor initProcessorFromEventHandlerData(TLEventProcessor tlEventProcessor) {
        tlEventProcessor.prefix = eventHandlerData.getModuleContext().getPrefix();
        if (eventHandlerData.useReactive()) {
            tlEventProcessor.handlerReactive = eventHandlerData.reactiveInstance();
            tlEventProcessor.useReactive = true;
            tlEventProcessor.requestClass =
                    new TypeReferenceWrapper<>(tlEventProcessor.handlerReactive.getRequestType());
            tlEventProcessor.responseClass =
                    new TypeReferenceWrapper<>(tlEventProcessor.handlerReactive.getReponseType());
            TLLogger logger = new TLLogger(tlEventProcessor.handlerReactive.getClass());
        } else {
            tlEventProcessor.handler = eventHandlerData.syncInstance();
            tlEventProcessor.useReactive = false;
            tlEventProcessor.requestClass = new TypeReferenceWrapper<>(tlEventProcessor.handler.getRequestType());
            tlEventProcessor.responseClass = new TypeReferenceWrapper<>(tlEventProcessor.handler.getReponseType());
        }

        return tlEventProcessor;
    }

    @SuppressWarnings("unchecked")
    private TLEventProcessor initProcessorFromEventHandler(TLEventProcessor tlEventProcessor) {
        tlEventProcessor.prefix = "";
        tlEventProcessor.handler = eventHandler;
        tlEventProcessor.requestClass = new TypeReferenceWrapper<>(eventHandler.getRequestType());
        tlEventProcessor.responseClass = new TypeReferenceWrapper<>(eventHandler.getReponseType());
        tlEventProcessor.useReactive = false;

        return tlEventProcessor;
    }

    @SuppressWarnings("unchecked")
    private TLEventProcessor initProcessorFromEventHandlerReactive(TLEventProcessor tlEventProcessor) {
        tlEventProcessor.prefix = "";
        tlEventProcessor.handlerReactive = eventHandlerReactive;
        tlEventProcessor.requestClass = new TypeReferenceWrapper<>(eventHandlerReactive.getRequestType());
        tlEventProcessor.responseClass = new TypeReferenceWrapper<>(eventHandlerReactive.getReponseType());
        tlEventProcessor.useReactive = true;

        return tlEventProcessor;
    }
}
