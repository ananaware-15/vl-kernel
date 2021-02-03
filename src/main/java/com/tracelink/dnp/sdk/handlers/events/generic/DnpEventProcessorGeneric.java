package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.utils.functional.Try;

import java.lang.annotation.Annotation;

public class DnpEventProcessorGeneric extends DnpEventProcessorRx<GenericTLObject, GenericTLObject> {

    private final GenericEventHandlerRx eventHandler;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    public DnpEventProcessorGeneric(DnpEventProcessorBuilder builder) {
        super(builder);

        this.eventHandler = Try.success(builder.getEventHandlerRx())
                .mapTry(GenericEventHandlerRx.class::cast)
                .orElseThrow(ex -> new IllegalArgumentException("Cannot cast "
                        + builder.getEventHandlerRx().getClass().getSimpleName()
                        + " to GenericEventHandlerRx", ex));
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
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return new String[0];
            }
        };

        return Try.success(handler);
    }
}
