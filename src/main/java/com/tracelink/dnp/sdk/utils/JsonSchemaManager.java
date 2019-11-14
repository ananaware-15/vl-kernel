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
import java.util.Optional;
import java.util.stream.Collectors;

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
    private Logger logger = LoggerFactory.getLogger(JsonSchemaManager.class);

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
                            .orElse(() -> {
                                return Try.failure(new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST,
                                        "Schema associated with " + topic + " does not exists."));
                            });
                } else {
                    return Try.success(topicToHeadersMap.get(topic));
                }
            } else {
                String eventName = format("%s/%s.json",
                        SCHEMAS_DIR_EVENTS, join(topicParts, ":"));
                logger.debug("Validating event: " + eventName);
                if (StringUtils.isEmpty(appName)) {
                    return Try.failure(new IllegalArgumentException("appName cannot be null or empty"));
                }
                return  SchemasRepo.getInstance().getEventSchemaForEventAndApp(appName, eventName)
                        .mapTry(JsonLoader::fromString);
            }
        } else {
            return Try.failure(new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST,
                    "Invalid topic:  " + topic));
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

    private Completable getErrorsFromReport(ProcessingReport processingReport) {
        String errors = join(toList(processingReport.iterator()).stream()
                .filter(msg -> msg.getLogLevel() == LogLevel.ERROR || msg.getLogLevel() == LogLevel.FATAL)
                .map(this::formatMessage)
                .collect(Collectors.toList()), ",");

        String errorMessage = "{\"validation-failed\": [" + errors + "]}";
        return Completable.error(new ProcessingException(errorMessage));
    }

//    private Try<String> handleValidationError(ProcessingReport processingReport, String jsonInput) {
//        logger.warn("*** Warning: Validation failed for jsonInput: " + jsonInput);
//
//        Try<String> isReportNull = checkIfReportNull(processingReport, jsonInput);
//
//        if (isReportNull.isFailure()) {
//            return isReportNull;
//        } else {
//            return isReportNull
//                    .filterTry(pr -> processingReport.isSuccess())
//                    .orElse(() -> this.getErrorsFromReport(processingReport));
//        }
//
//    }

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

    /**
     * Completes the method if validation passes, otherwise return an error
     *
     * @param processingReport ProcessingReport
     * @param jsonInput Input Json
     * @return Completable
     */
    private Completable processValidationReport(ProcessingReport processingReport, String jsonInput) {
        return Single.just(processingReport)
                .flatMapCompletable(pr -> {
                    if (pr.isSuccess()) {
                        return Completable.complete();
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
    private Completable validate(JsonNode schema, String jsonInput) {
        return createJSONObject(jsonInput)
                .flatMap(jsonNode -> Single.fromCallable(() -> validator.validate(schema, jsonNode)))
                .filter(Objects::nonNull)
                .switchIfEmpty(Maybe.error(new NullPointerException("Invalid processing report")))
                .flatMapCompletable(pr -> this.processValidationReport(pr, jsonInput));
    }

    /**
     * Helper method to convert Json string to JsonNode
     *
     * @param jsonInput Input Json
     * @return Single of JsonNode
     */
    private Single<JsonNode> createJSONObject(String jsonInput) {
        return Single.fromCallable(() -> JsonLoader.fromString(jsonInput));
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
    public Completable validateJson(String appName, String jsonInput, String topic) {
        if (jsonInput == null || isEmpty(topic)) {
            return Completable.error(new IllegalArgumentException(
                            "Validation failed for jsonInput. Invalid input arguments."));
        } else {
            return retrieveSchema(appName, topic)
                    .map(Single::just)
                    .getOrElseGet(Single::error)
                    .flatMapCompletable(schema -> validate(schema, jsonInput))
                    .doOnComplete(() -> logger.debug("Passed event validation"))
                    .doOnError(ign -> logger.error("*** Warning: Validation failed for input: "
                            + new JsonObject(jsonInput).encodePrettily()))
                    .doOnError(ex -> logger.debug("Validation message: "
                            + ex.getMessage()));
        }
    }
}
