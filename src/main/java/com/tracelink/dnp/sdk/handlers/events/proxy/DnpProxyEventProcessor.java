package com.tracelink.dnp.sdk.handlers.events.proxy;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;

import java.lang.annotation.Annotation;

public class DnpProxyEventProcessor extends DnpEventProcessorRx<GenericTLObject, GenericTLObject> {

    private final ProxyEventHandlerRx eventHandler;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    public DnpProxyEventProcessor(DnpEventProcessorBuilder builder) {
        super(builder);

        this.eventHandler = Try.success(builder.getEventHandlerRx())
                .mapTry(ProxyEventHandlerRx.class::cast)
                .orElseThrow(ex -> new IllegalArgumentException("cannot cast "
                        + builder.getEventHandlerRx().getClass().getSimpleName()
                        + " to ProxyEventHandlerRx", ex));
    }

    @Override
    protected Try<TLHandler> getAnnotationInformation() {
        var handler = new TLHandler() {

            @Override
            public Class<? extends Annotation> annotationType() {
                return TLHandler.class;
            }

            @Override
            public String input() {
                return eventHandler.getInput();
            }

            @Override
            public boolean disableTranslation() {
                return false;
            }

            @Override
            public boolean disableLinking() {
                return eventHandler.getDisableLinking();
            }

            @Override
            public String output() {
                return eventHandler.getOutput();
            }

            @Override
            public String[] publish() {
                return new String[0];
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] policies() {
                return eventHandler.getPolicies();
            }

            @Override
            public String[] enforcementPoints() {
                return eventHandler.getEnforcementPoints();
            }
        };

        return Try.success(handler);
    }
}
