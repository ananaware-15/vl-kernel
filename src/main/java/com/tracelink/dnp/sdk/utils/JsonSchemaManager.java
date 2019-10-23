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
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.net.URL;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.apache.commons.collections4.IteratorUtils.toList;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;
import static org.apache.commons.lang3.StringUtils.splitByWholeSeparatorPreserveAllTokens;

public class JsonSchemaManager {

    private static final JsonSchemaManager INSTANCE = new JsonSchemaManager();
    private JsonValidator validator = JsonSchemaFactory.byDefault().getValidator();
    private Map<String, JsonNode> topicToSchemaMap;
    private Logger logger = LoggerFactory.getLogger(JsonSchemaManager.class);

    private JsonSchemaManager() {
        this.topicToSchemaMap = Maps.newHashMap();
    }

    public static JsonSchemaManager getInstance() {
        return INSTANCE;
    }

    private Try<String> buildResourcePathFromTopic(String topic) {
        if (topic.contains(":")) {
            String[] topicParts = splitByWholeSeparatorPreserveAllTokens(topic, ":");
            Optional<URL> resource = Optional.ofNullable(getClass().getClassLoader().getResource("schemas"));
            if (resource.isPresent()) {
                String getSchemaUri = resource.get().getPath();
                if (topicParts.length > 0 && topicParts[0].contains("headers")) {
                    return Try.of(() -> format(getSchemaUri + "/%s/%s.json",
                        topicParts[0], join(topicParts, ":")));
                } else {
                    return Try.of(() -> format(getSchemaUri + "/%s.json",
                            topic));
                }
            } else {
                return Try.failure(new IllegalArgumentException("Invalid schema path specified"));
            }
        } else {
            return Try.failure(new IllegalArgumentException("Unknown topic specification"));
        }
    }

    private Try<JsonNode> retrieveSchema(String topic) {
        if (!topicToSchemaMap.containsKey(topic)) {
            return buildResourcePathFromTopic(topic)
                    .peek(uri -> {
                        logger.debug(uri);
                    })
                    .map(ResourceUtils::loadResource)
                    .mapTry(JsonLoader::fromString)
                    .peek(schema -> topicToSchemaMap.put(topic, schema))
                    .orElse(() -> {
                        return Try.failure(new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST,
                                "Schema associated with " + topic + " does not exists."));
                    });
        } else {
            return Try.success(topicToSchemaMap.get(topic));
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

    private Try<String> getErrorsFromReport(ProcessingReport processingReport) {
        String errors = join(toList(processingReport.iterator()).stream()
                .filter(msg -> msg.getLogLevel() == LogLevel.ERROR || msg.getLogLevel() == LogLevel.FATAL)
                .map(this::formatMessage)
                .collect(Collectors.toList()), ",");

        String errorMessage = "{\"validation-failed\": [" + errors + "]}";
        logger.error(errorMessage);
        return Try.failure(new ProcessingException(errorMessage));
    }

    private Try<String> handleValidationError(ProcessingReport processingReport, String jsonInput) {
        logger.warn("*** Warning: Validation failed for jsonInput: " + jsonInput);

        Try<String> isReportNull = checkIfReportNull(processingReport, jsonInput);

        if (isReportNull.isFailure()) {
            return isReportNull;
        } else {
            return isReportNull
                    .filterTry(pr -> processingReport.isSuccess())
                    .orElse(() -> this.getErrorsFromReport(processingReport));
        }

    }

    private Try<String> checkIfReportNull(ProcessingReport processingReport, String jsonInput) {
        return Optional.ofNullable(processingReport)
                .map(pr -> Try.success(jsonInput))
                .orElseGet(() -> {
                    logger.error("Validator returned a null processing report. Unknown error.");
                    return Try.failure(
                            new ProcessingException("Validator returned a null processing report. Unknown error.")
                    );
                });
    }

    private Try<String> processValidationReport(ProcessingReport processingReport, String jsonInput) {
        return Try.of(() -> processingReport)
                .filter(pr -> processingReport.isSuccess())
                .map(pr -> jsonInput)
                .orElse(() -> this.handleValidationError(processingReport, jsonInput));
    }

    private Try<String> validate(JsonNode schema, String jsonInput) {
        return createJSONObject(jsonInput)
                .mapTry(jsonNode -> validator.validate(schema, jsonNode))
                .flatMapTry(pr -> this.processValidationReport(pr, jsonInput));
    }

    private Try<JsonNode> createJSONObject(String jsonInput) {
        return Try.of(() -> JsonLoader.fromString(jsonInput));
    }

    /**
     * Validate the JSON input against the JSON schema.
     *
     * @param jsonInput The JSON string to be validated
     * @param topic     The topic of the schema to validate
     * @return Return input string in Success() if valid
     */
    public Try<String> validateJson(String jsonInput, String topic) {
        if (jsonInput == null || isEmpty(topic)) {
            return Try.failure(
                    new IllegalArgumentException(
                            "*** Error: Validation failed for jsonInput. Invalid input arguments."
                    )
            );
        } else {
            return retrieveSchema(topic)
                    .flatMapTry(schema -> validate(schema, jsonInput));

        }
    }
}
