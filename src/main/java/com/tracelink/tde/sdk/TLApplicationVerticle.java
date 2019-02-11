package com.tracelink.tde.sdk;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.functional.Try;

import java.util.ArrayList;
import java.util.List;

public abstract class TLApplicationVerticle extends TLBaseVerticle {

    class EventHandlerData {
        Class handler;
        TLEventHandler syncInstance;
        TLEventHandlerReactive reactiveInstance;
        String inputEvent;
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
                .peek(evt -> System.out.println("Event Handler: " + evt))
                .forEach(this::registerEvent);
        }).onFailure(Throwable::printStackTrace);
    }

    private EventHandlerData registerEvent(EventHandlerData handlerData) {
        final TLHandler annotation = annotationProcessor.getAnnotation(handlerData.handler, TLHandler.class);
        handlerData.inputEvent = annotation.input();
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
        eventHandlers.add(eventHandlerData);
        return eventHandlerData;
    }

    protected abstract String getBasePackage();

}
