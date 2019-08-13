package com.tracelink.tde.sdk.events;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.context.DefaultClients;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.utils.TLLogger;
import io.reactivex.disposables.Disposable;
import io.vertx.reactivex.core.eventbus.MessageConsumer;

import java.util.Objects;

public class EventHandlerData {

    private final Class handler;
    private final TLEventHandler syncInstance;
    private final TLEventHandlerReactive reactiveInstance;
    private final String inputEvent;
    private final boolean useReactive;
    private MessageConsumer<String> eventBusHandler;
    private ModuleContext moduleContext;

    private EventHandlerData(EventHandlerDataBuilder builder) {
        this.inputEvent = builder.inputEvent;
        this.moduleContext = builder.moduleContext;
        if (Objects.nonNull(builder.syncInstance)) {
            this.syncInstance = builder.syncInstance;
            this.reactiveInstance = null;
            useReactive = false;
        } else {
            this.reactiveInstance = builder.reactiveInstance;
            this.syncInstance = null;
            useReactive = true;
        }
        this.handler = builder.handler;
    }

    public static EventHandlerDataBuilder builder() {
        return new EventHandlerDataBuilder();
    }

    public Class handler() {
        return handler;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public TLEventHandler syncInstance() {
        return syncInstance;
    }

    public TLEventHandlerReactive reactiveInstance() {
        return reactiveInstance;
    }

    public String inputEvent() {
        return inputEvent;
    }

    public boolean useReactive() {
        return useReactive;
    }

    public MessageConsumer<String> eventBusHandler() {
        return eventBusHandler;
    }

    public void setEventBusHandler(MessageConsumer<String> eventBusHandler) {
        this.eventBusHandler = eventBusHandler;
    }

    public static final class EventHandlerDataBuilder {
        private Class handler;
        private TLEventHandler syncInstance = null;
        private TLEventHandlerReactive reactiveInstance = null;
        private String inputEvent;
        private ModuleContext moduleContext;

        private EventHandlerDataBuilder() {
        }

        public EventHandlerDataBuilder withHandler(Class handler) {
            this.handler = handler;
            return this;
        }

        public EventHandlerDataBuilder withModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
            return this;
        }

        /**
         * set the sync event handler on the builder
         * @param syncInstance the sync instance
         * @return the builder
         * @throws HttpCodedException if an error occurs
         */
        public EventHandlerDataBuilder withSyncInstance(TLEventHandler syncInstance) throws HttpCodedException {
            this.syncInstance = syncInstance;
            this.syncInstance.setLogger(new TLLogger(syncInstance.getClass()));

            AWSClient awsClient = new TLAwsClient();
            Clients clients = new DefaultClients(null, awsClient, null);
            Context handlerContext = DefaultContext.builder()
                    .withClients(clients)
                    .build();
            this.syncInstance.preRegister(handlerContext);

            return this;
        }

        /**
         * set the reactive event handler on the builder
         * @param reactiveInstance the reactive instance
         * @return the builder
         */
        public EventHandlerDataBuilder withReactiveInstance(TLEventHandlerReactive reactiveInstance) {
            this.reactiveInstance = reactiveInstance;
            this.reactiveInstance.setLogger(new TLLogger(reactiveInstance.getClass()));
            return this;
        }

        public EventHandlerDataBuilder withInputEvent(String inputEvent) {
            this.inputEvent = inputEvent;
            return this;
        }

        public EventHandlerData build() {
            return new EventHandlerData(this);
        }
    }

    @Override
    public String toString() {
        if (useReactive()) {
            return "Handler Reactive: " + inputEvent + " " + reactiveInstance.getClass().getName();
        } else {
            return "Handler Blocking: " + inputEvent + " " + syncInstance.getClass().getName();
        }
    }
}
