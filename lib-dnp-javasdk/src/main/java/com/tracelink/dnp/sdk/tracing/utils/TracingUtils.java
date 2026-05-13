package com.tracelink.dnp.sdk.tracing.utils;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.vertx.core.spi.tracing.TagExtractor;
import org.apache.commons.lang3.tuple.Pair;

public class TracingUtils {

    /**
     * Generate a tracing-related log in a common format.
     *
     * @param methodName    - abbreviation of name of tracing operation
     * @param operationName - name of operation, passed in via client
     * @param logString     - string to be logged
     * @return the formatted log string
     */
    public static String formatLog(String methodName, String operationName, String logString) {
        return String.format("TLOpenTelemetryVertxTracer: [%s] [%s] %s", methodName, operationName, logString);
    }

    /**
     * Extract tags from a given object and return them as well as a unique identifier for this operation.
     *
     * @param obj          - object containing key/value pairs of tags
     * @param tagExtractor - object containing logic to extract tags from the above object
     * @param client       - true if this operation is on the client side
     * @param <T>          - type of object containing tags
     * @return Pair of Attributes and operation identifier
     */
    public static <T> Pair<Attributes, String> processTags(T obj, TagExtractor<T> tagExtractor, boolean client) {
        AttributesBuilder builder = Attributes.builder();
        int len = tagExtractor.len(obj);
        boolean receivedDbSystem = false;
        String processingId = "";
        for (int idx = 0; idx < len; idx++) {
            String name = tagExtractor.name(obj, idx);
            String value = tagExtractor.value(obj, idx);
            switch (name) {
                case "peer.address":
                    builder.put("network.peer.address", value);
                    builder.put(name, value);
                    break;
                case "peer.port":
                    builder.put("network.peer.port", value);
                    builder.put(name, value);
                    break;
                case "message_bus.destination":
                    builder.put("messaging.destination.name", value);
                    builder.put(name, value);
                    break;
                case "message_bus.system":
                    builder.put("messaging.system", value);
                    break;
                case "message_bus.operation":
                    builder.put("messaging.operation", value);
                    break;
                case "db.type":
                    if (!receivedDbSystem) {
                        builder.put("db.system", value);
                    }
                    builder.put(name, value);
                    break;
                case "db.system":
                    receivedDbSystem = true;
                    builder.put(name, value);
                    break;
                case "http.method":
                    builder.put("http.request.method", value);
                    builder.put(name, value);
                    break;
                case "http.url":
                    if (client) {
                        builder.put("url.full", value);
                    }
                    builder.put(name, value);
                    break;
                case "http.status_code":
                    builder.put("http.response.status_code", value);
                    builder.put(name, value);
                    break;
                case "http.path":
                    builder.put("url.path", value);
                    break;
                case "http.query":
                    builder.put("url.query", value);
                    break;
                case "spanOperationType":
                    builder.put("opus.spanOperationType", value);
                    break;
                case "operationIdentifier":
                    builder.put("opus.operationIdentifier", value);
                    break;
                case "processingIdentifier":
                    builder.put("opus.processingIdentifier", value);
                    processingId = value;
                    break;
                case "moduleName":
                    builder.put("opus.moduleName", value);
                    break;
                case "applicationName":
                    builder.put("opus.applicationName", value);
                    break;
                case "applicationId":
                    builder.put("opus.applicationId", value);
                    break;
                case "deploymentId":
                    builder.put("opus.deploymentId", value);
                    break;
                case "manifestId":
                    builder.put("opus.manifestId", value);
                    break;
                case "ownerId":
                    builder.put("opus.ownerId", value);
                    break;
                case "contextualOwnerId":
                    builder.put("opus.contextualOwnerId", value);
                    break;
                case "licensePlate":
                    builder.put("opus.licensePlate", value);
                    processingId = value;
                    break;
                case "eventTopic":
                    builder.put("opus.eventTopic", value);
                    break;
                case "targetEventPrefix":
                    builder.put("opus.targetEventPrefix", value);
                    break;
                case "messageService":
                    builder.put("opus.messageService", value);
                    break;
                case "messageType":
                    builder.put("opus.messageType", value);
                    break;
                case "msgProcessingIdentifier":
                    builder.put("opus.msgProcessingIdentifier", value);
                    break;
                default:
                    builder.put(name, value);
                    break;
            }
        }
        return Pair.of(builder.build(), processingId);
    }

    /**
     * Start a span.
     *
     * @param span       - span
     * @param attributes - attributes (tags)
     * @return Span object
     */
    public static Span startSpan(SpanBuilder span, Attributes attributes) {
        span.setAllAttributes(attributes);
        return span.startSpan();
    }
}
