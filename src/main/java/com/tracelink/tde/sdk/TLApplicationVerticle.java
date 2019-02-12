package com.tracelink.tde.sdk;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.events.TLEventProcessor;
import com.tracelink.tde.sdk.functional.Try;
import io.reactivex.disposables.Disposable;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public abstract class TLApplicationVerticle extends TLBaseVerticle {
    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);

    class EventHandlerData {
        Class handler;
        TLEventHandler syncInstance;
        TLEventHandlerReactive reactiveInstance;
        String inputEvent;
        Disposable eventBusHandle;
    }

    private AnnotationProcessor annotationProcessor;
    private List<EventHandlerData> eventHandlers = new ArrayList<>();

    @Override
    protected String getVerticleName() {
        return null;
    }

    @Override
    protected void run() {

    }

    @Override
    protected void stopDelegates() throws Exception {
    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {
        annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        Try.run(() -> {
            annotationProcessor.findAnnotatedClasses(getBasePackage(), TLHandler.class).stream()
                .map(this::convertToHandlerData)
                .peek(evt -> logger.info("Event Handler found: " + evt))
                .forEach(this::registerEvent);
        }).onFailure(Throwable::printStackTrace);
    }

    private EventHandlerData registerEvent(EventHandlerData handlerData) {
        final TLHandler annotation = annotationProcessor.getAnnotation(handlerData.handler, TLHandler.class);
        handlerData.inputEvent = annotation.input();

        TLEventProcessor demoProcessor = null;
        if (handlerData.syncInstance != null ){
            demoProcessor = new TLEventProcessor<>(vertx, handlerData.syncInstance);
        } else {
            demoProcessor = new TLEventProcessor<>(vertx, handlerData.reactiveInstance);
        }
        handlerData.eventBusHandle = demoProcessor.register();

        return handlerData;
    }

    private EventHandlerData convertToHandlerData(Class handler) {
        final Object instance;
        try {
            instance = handler.newInstance();
        } catch (Exception e) {
            throw new
                    IllegalArgumentException("The class " + handler.getSimpleName() + " is not a valid event handler");
        }

        EventHandlerData eventHandlerData = new EventHandlerData();
        eventHandlerData.handler = handler;
        if (instance instanceof TLEventHandlerReactive) {
            eventHandlerData.reactiveInstance = (TLEventHandlerReactive)instance;
        } else {
            if (instance instanceof TLEventHandler) {
                eventHandlerData.syncInstance = (TLEventHandler) instance;
            } else {
                throw
                    new IllegalArgumentException(
                            "The class " + handler.getSimpleName() + " is not a valid event handler");
            }
        }

        final TLHandler annotation = annotationProcessor.getAnnotation(handler, TLHandler.class);
        eventHandlerData.inputEvent = annotation.input();
        System.out.println("Input:" + eventHandlerData.inputEvent);

        eventHandlers.add(eventHandlerData);

        return eventHandlerData;
    }

    protected abstract String getBasePackage();

}
