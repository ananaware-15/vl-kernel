package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Maps;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.ValidationMessage;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;

public class JsonSchemaManager {
    private static final String EVENTS_KEY = "events";
    private static final String TYPES_KEY = "types";
    private static final String RELATIONSHIPS_KEY = "relationships";
    private static final Map<String, JsonSchemaManager> INSTANCES = Maps.newConcurrentMap();
    private static final String[] TLDB_CONSTRAINT_FIELDS = {"id", "schemaId", "schemaVersion", "objectType"};
    private JsonSchemaFactory jsonSchemaFactoryInternal = null;
    private final Map<String, JsonSchema> topicToHeadersMap = Maps.newHashMap();
    private final String deployedAt;

    private JsonSchemaManager(String deployedAt) {
        this.deployedAt = deployedAt;
    }

    /**
     * Get the JsonSchemaManager instance for the given module.
     *
     * @param moduleContext - Module context
     * @return JsonSchemaManager instance (creatd on first access)
     */
    public static JsonSchemaManager getInstance(ModuleContext moduleContext) {
        String key = instanceKey(moduleContext);
        return INSTANCES.computeIfAbsent(key, k -> new JsonSchemaManager(moduleContext.getDeployedAt()));
    }

    private static String instanceKey(ModuleContext moduleContext) {
        return moduleContext.getModuleType() + moduleContext.getDeployedAt();
    }

    private JsonSchemaFactory getJsonSchemaFactory() throws SchemaValidationException {
        if (jsonSchemaFactoryInternal == null) {
            jsonSchemaFactoryInternal = JsonSchemaFactoryBuilder.getDefault(deployedAt);
        }
        return jsonSchemaFactoryInternal;
    }

    /**
     * Note: For types and relationships schema, the below schema retrieved will have some of the TLDB
     * required fields mentioned in TLDB_CONSTRAINT_FIELDS removed.
     * @param vertx vertx instance
     * @param appName appName
     * @param topic topic
     * @param contextLogger contextLogger
     * @return JsonSchema for given topic
     */
    private Maybe<JsonSchema> retrieveSchema(Vertx vertx, String appName, String topic, ContextLogger contextLogger) {
        if (topic.contains(":")) {
            if (topicToHeadersMap.containsKey(topic)) {
                return Maybe.just(topicToHeadersMap.get(topic));
            }

            // If not header load event from cache or populate cache
            if (!topic.contains("headers:")) {
                if (StringUtils.isEmpty(appName)) {
                    return Maybe.error(new BadRequestException("appName cannot be null or empty"));
                }
                String eventName = format("%s/%s.json", EVENTS_KEY, topic);
                String typeName = format("%s/%s.json", TYPES_KEY, topic);
                String relationshipName =  format("%s/%s.json", RELATIONSHIPS_KEY, topic);
                return SchemasRepo.getInstance(vertx, contextLogger).getSchemasForApp(appName)
                    .flatMap(mapOfSchemas -> Maybe.fromCallable(() -> {
                        if (contextLogger.isTraceEnabled()) {
                            contextLogger.trace("Found {} schemas for app: {}", mapOfSchemas.size(), appName);
                            mapOfSchemas.forEach((name, schemaDesc) ->
                                    contextLogger.trace("-- Schema name : {}", name));
                        }
                        contextLogger.debug("Looking for schema : " + typeName);
                        if (mapOfSchemas.get(eventName) != null) {
                            contextLogger.debug("Schema type [event] found for topic: [{}] and application: [{}]",
                                    topic, appName);
                            return mapOfSchemas.get(eventName);
                        } else if (mapOfSchemas.get(typeName) != null) {
                            contextLogger.debug("Schema type [type] found for topic: [{}] and application: [{}]",
                                    topic, appName);
                            String schema = mapOfSchemas.get(typeName);
                            return removeTldbRequiredFields(schema);
                        } else if (mapOfSchemas.get(relationshipName) != null) {
                            contextLogger.debug("Schema type [relationship] found for topic: [{}] and "
                                    + "application: [{}]", topic, appName);
                            String schema = mapOfSchemas.get(relationshipName);
                            return removeTldbRequiredFields(schema);
                        }
                        String errMsg = String.format("Failed to find schema for topic %s and application %s",
                                topic, appName);
                        throw new BadRequestException(errMsg);
                    }))
                    .map(schema -> getJsonSchemaFactory().getSchema(schema));
            }

            // If header load header
            return Try.of(() -> format("/schemas/headers/%s.json", topic))
                    .map(ResourceUtils::loadResource)
                    .mapTry(schema -> getJsonSchemaFactory().getSchema(schema))
                    .peek(schema -> topicToHeadersMap.put(topic, schema))
                    .orElse(() -> Try.failure(new BadRequestException("Schema associated with " + topic
                            + " does not exists.")))
                    .toMaybe();
        } else {
            return Maybe.error(new BadRequestException("Invalid topic:  " + topic));
        }
    }

    /**
     * Remove the TLDB "required" fields listed in TLDB_CONSTRAINT_FIELDS from the given schema
     * @param schema schema to be updated
     * @return String of updated schema
     */
    private String removeTldbRequiredFields(String schema) {
        return JsonObject.fromJson(schema)
                .map(jsonSchema -> {
                    String schemaType = jsonSchema.getString("schemaType");
                    if (schemaType != null && schemaType.equals("TLDB")) {
                        if (jsonSchema.getJsonArray("required") != null) {
                            JsonArray currentFields = jsonSchema.getJsonArray("required");
                            Arrays.stream(TLDB_CONSTRAINT_FIELDS).forEach(currentFields::remove);
                        }
                    }
                    return jsonSchema;
                }).map(Object::toString)
                .orElseThrow(ex -> new InternalException("Failed to remove TLDB fields from schema", ex));
    }

    private Try<Void> processValidationReport(Set<ValidationMessage> errorList) {

        if (errorList.size() > 0) {
            String errors = join(errorList.stream()
                    .map(ValidationMessage::getMessage)
                    .map(msg -> "\"" + msg + "\"")
                    .collect(Collectors.toList()), ",");

            String errorMessage = "{\"validation-failed\": [" + errors + "]}";
            return Try.failure(new SchemaValidationException(errorMessage));
        } else {
            return Try.success(null);
        }
    }

    /**
     * Helper method to validate json
     * Will either complete this method or return an error if validation fails
     *
     * @param schema Schema to validate the input against
     * @param jsonInput input json
     * @return Completable
     */
    private Try<Void> validate(JsonSchema schema, String jsonInput) {
        var obj = createJSONObject(jsonInput);

        var processed = obj.mapTry(schema::validate)
                .filter(Objects::nonNull)
                .mapException(e -> new NullPointerException("Invalid processing report"));
        return processed.flatMap(this::processValidationReport);
    }

    /**
     * Helper method to convert Json string to JsonNode
     *
     * @param jsonInput Input Json
     * @return Single of JsonNode
     */
    private Try<JsonNode> createJSONObject(String jsonInput) {
        return Try.of(() -> Json.IMPL.getMapper().readTree(jsonInput));
    }

    /**
     * Validate the JSON input against the JSON schema.
     * This is used for validating both events and headers
     *
     *
     * @param vertx the vertx instance
     * @param appName app name
     * @param jsonInput The JSON string to be validated
     * @param topic     The topic of the schema to validate
     * @param contextLogger the context logger
     * @return Return input string in Success() if valid
     */
    public Completable validateJson(Vertx vertx, String appName, String jsonInput,
            String topic, ContextLogger contextLogger) {
        if (jsonInput == null || isEmpty(topic)) {
            contextLogger.error("Invalid arguments found while trying to validate json, either jsonInput is null "
                    + "or topic is empty");
            return Completable.error(new SchemaValidationException(
                            "Validation failed for jsonInput. Invalid input arguments."));
        } else {
            return retrieveSchema(vertx, appName, topic, contextLogger)
                    .flatMapCompletable(schema -> validate(schema, jsonInput)
                                .map(Completable::complete)
                                .getOrElseGet(Completable::error));
        }
    }
}
