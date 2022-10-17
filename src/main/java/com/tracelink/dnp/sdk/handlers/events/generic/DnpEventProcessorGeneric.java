package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.stream.Collectors;

public class DnpEventProcessorGeneric extends DnpEventProcessorRx<GenericTLObject, GenericTLObject> {

    private final GenericEventHandlerRx eventHandler;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    public DnpEventProcessorGeneric(DnpEventProcessorBuilder builder) {
        super(builder, false);

        this.eventHandler = Try.success(builder.getEventHandlerRx())
                .mapTry(GenericEventHandlerRx.class::cast)
                .orElseThrow(ex -> new IllegalArgumentException("Cannot cast "
                        + builder.getEventHandlerRx().getClass().getSimpleName()
                        + " to GenericEventHandlerRx", ex));

        // Setup own metrics
        String[] dataObjectParts = eventHandler.getDataObject().split(":");
        if (dataObjectParts.length > 1) {
            String temp = dataObjectParts[0];
            dataObjectParts[0] = dataObjectParts[1];
            dataObjectParts[1] = temp;
        }

        String dataObject = Arrays.stream(dataObjectParts)
                .flatMap(part -> Arrays.stream(part.split("-")))
                .map(StringUtils::capitalize)
                .collect(Collectors.joining(""));

        String className = StringUtils.capitalize(eventHandler.getEventType().toString()) + dataObject + "Handler";
        String metricName = String.join(".",
                builder.getEventHandlerRx().getClass().getPackageName(),
                className);

        setupMetrics(metricName);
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
                return eventHandler.isDisableTranslation();
            }

            @Override
            public boolean disableLinking() {
                return eventHandler.isDisableLinking();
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
