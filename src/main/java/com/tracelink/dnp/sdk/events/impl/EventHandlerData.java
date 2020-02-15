package com.tracelink.dnp.sdk.events.impl;

import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.awsclient.TLAwsClient;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TLLogger;
import io.vertx.reactivex.core.eventbus.MessageConsumer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class EventHandlerData<T extends TLObject, V extends TLObject> {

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
        this.applicationPolicies = builder.applicationPolicies;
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

    public List<String> getApplicationPolicies() {
        return applicationPolicies;
    }

    private List<String> applicationPolicies = new ArrayList<>();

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

    public TLEventHandlerReactive<T, V> reactiveInstance() {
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

        private List<String> applicationPolicies = new ArrayList<>();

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
            Clients clients = DefaultClients.builder()
                    .withEvents(null)
                    .withAWSClient(awsClient)
                    .withDatabase(null)
                    .build();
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

        public EventHandlerDataBuilder withPolices(String[] policies) {
            this.applicationPolicies.addAll(Arrays.asList(policies));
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
