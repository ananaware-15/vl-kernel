package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.github.fge.jackson.JsonLoader;
import com.github.fge.jsonschema.core.exceptions.ProcessingException;
import com.github.fge.jsonschema.core.report.LogLevel;
import com.github.fge.jsonschema.core.report.ProcessingMessage;
import com.github.fge.jsonschema.core.report.ProcessingReport;
import com.github.fge.jsonschema.main.JsonSchemaFactory;
import com.github.fge.jsonschema.main.JsonValidator;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.TLApplicationVerticle.EVENTS_KEY;
import static com.tracelink.dnp.sdk.TLApplicationVerticle.SCHEMAS_DIR_EVENTS;
import static java.lang.String.format;
import static org.apache.commons.collections4.IteratorUtils.toList;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;
import static org.apache.commons.lang3.StringUtils.splitByWholeSeparatorPreserveAllTokens;

public class JsonSchemaManager {

    private static final JsonSchemaManager INSTANCE = new JsonSchemaManager();
    private JsonValidator validator = JsonSchemaFactory.byDefault().getValidator();
    private Map<String, JsonNode> topicToHeadersMap;

    private JsonSchemaManager() {
        this.topicToHeadersMap = Maps.newHashMap();
    }

    public static JsonSchemaManager getInstance() {
        return INSTANCE;
    }


    private Try<JsonNode> retrieveSchema(String appName, String topic) {
        if (topic.contains(":")) {
            String[] topicParts = splitByWholeSeparatorPreserveAllTokens(topic, ":");
            String headers = topicParts[0];
            if (headers.length() > 0 && StringUtils.equals(headers, "headers")) {
                if (!topicToHeadersMap.containsKey(topic)) {
                    return Try.of(() -> format("/schemas/%s/%s.json",
                            topicParts[0], join(topicParts, ":")))
                            .map(ResourceUtils::loadResource)
                            .mapTry(JsonLoader::fromString)
                            .peek(schema -> topicToHeadersMap.put(topic, schema))
                            .orElse(() -> Try.failure(new IllegalArgumentException("Schema associated with " + topic
                                    + " does not exists.")));
                } else {
                    return Try.success(topicToHeadersMap.get(topic));
                }
            } else {
                String eventName = format("%s/%s.json", EVENTS_KEY, join(topicParts, ":"));
                if (StringUtils.isEmpty(appName)) {
                    return Try.failure(new IllegalArgumentException("appName cannot be null or empty"));
                }
                return  SchemasRepo.getInstance().getSchemaForEventAndApp(appName, eventName)
                        .mapTry(JsonLoader::fromString);
            }
        } else {
            return Try.failure(new BadRequestException("Invalid topic:  " + topic));
        }
    }

    private String formatMessage(ProcessingMessage message) {
        String fields = join(toList(message.asJson().fields()).stream()
                .filter(entry -> !entry.getKey().toLowerCase().equals("required"))
                .filter(entry -> !entry.getKey().toLowerCase().equals("domain"))
                .filter(entry -> !entry.getKey().toLowerCase().equals("schema"))
                .filter(entry -> !entry.getKey().toLowerCase().equals("ignored"))
                .map(entry -> "\"" + entry.getKey() + "\":" + entry.getValue())
                .collect(Collectors.toList()), ",");
        return format("{%s}", fields);
    }

    private Try<Void> getErrorsFromReport(ProcessingReport processingReport) {
        String errors = join(toList(processingReport.iterator()).stream()
                .filter(msg -> msg.getLogLevel() == LogLevel.ERROR || msg.getLogLevel() == LogLevel.FATAL)
                .map(this::formatMessage)
                .collect(Collectors.toList()), ",");

        String errorMessage = "{\"validation-failed\": [" + errors + "]}";
        return Try.failure(new ProcessingException(errorMessage));
    }

    /**
     * Completes the method if validation passes, otherwise return an error
     *
     * @param processingReport ProcessingReport
     * @param jsonInput Input Json
     * @return Completable
     */
    private Try<Void> processValidationReport(ProcessingReport processingReport, String jsonInput) {
        return Try.ofNullable(processingReport)
                .flatMap(pr -> {
                    if (pr.isSuccess()) {
                        return Try.success(null);
                    } else {
                        return getErrorsFromReport(pr);
                    }
                });
    }

    /**
     * Helper method to validate json
     * Will either complete this method or return an error if validation fails
     *
     * @param schema Schema to validate the input against
     * @param jsonInput input json
     * @return Completable
     */
    private Try<Void> validate(JsonNode schema, String jsonInput) {
        return createJSONObject(jsonInput)
                .mapTry(jsonNode -> validator.validate(schema, jsonNode))
                .filter(Objects::nonNull)
                .mapException(e -> new NullPointerException("Invalid processing report"))
                .flatMap(pr -> this.processValidationReport(pr, jsonInput));
    }

    /**
     * Helper method to convert Json string to JsonNode
     *
     * @param jsonInput Input Json
     * @return Single of JsonNode
     */
    private Try<JsonNode> createJSONObject(String jsonInput) {
        return Try.of(() -> JsonLoader.fromString(jsonInput));
    }

    /**
     * Validate the JSON input against the JSON schema.
     * This is used for validating both events and headers
     *
     *
     * @param appName app name
     * @param jsonInput The JSON string to be validated
     * @param topic     The topic of the schema to validate
     * @return Return input string in Success() if valid
     */
    public Try<Void> validateJson(String appName, String jsonInput, String topic) {
        if (jsonInput == null || isEmpty(topic)) {
            return Try.failure(new IllegalArgumentException(
                            "Validation failed for jsonInput. Invalid input arguments."));
        } else {
            return retrieveSchema(appName, topic)
                    .flatMap(schema -> validate(schema, jsonInput));
        }


    }
}
