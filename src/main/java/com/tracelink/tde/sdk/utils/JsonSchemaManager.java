package com.tracelink.tde.sdk.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.github.fge.jsonschema.exceptions.ProcessingException;
import com.github.fge.jsonschema.main.JsonSchemaFactory;
import com.github.fge.jsonschema.main.JsonValidator;
import com.github.fge.jsonschema.report.LogLevel;
import com.github.fge.jsonschema.report.ProcessingMessage;
import com.github.fge.jsonschema.report.ProcessingReport;
import com.github.fge.jsonschema.util.JsonLoader;
import com.google.common.collect.Maps;
import com.hazelcast.com.eclipsesource.json.Json;
import com.tracelink.tde.sdk.functional.Try;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import org.apache.commons.io.IOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static io.vertx.core.json.Json.decodeValue;
import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings("FieldCanBeLocal")
public class JsonSchemaManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(JsonSchemaManager.class);
    private static final HashMap<String, JsonNode> JSON_SCHEMA_MAP = new HashMap<>();
    private static JsonValidator validator = JsonSchemaFactory.byDefault().getValidator();
    private static String schemaListPath = "/ms_schema_topic_map.txt";
    private static String schemaTopicMapPath = "/ms_schema_class_to_topic_map.txt";
    private static Map<String, String> topicMap;
    private static Boolean isInitialized = false;

    private static void addJsonSchemaLocationToMap(String topic, String schemaLocation) throws RuntimeException {
        InputStream schemaResourceStream = JsonSchemaManager.class
                .getResourceAsStream("/" + schemaLocation + ".json");
        if (schemaResourceStream == null) {
            LOGGER.error("*** ERROR: '" + schemaLocation + "' can not be found in the 'resources' directory.");
            throw new RuntimeException("*** ERROR: '" + schemaLocation
                    + "' can not be found in the 'resources' directory.");
        } else {
            try {
                // This code will throw an exception if the schema is invalid json
                Json.parse(new InputStreamReader(schemaResourceStream, "UTF-8"));

                JsonNode jsonSchemaNode = JsonLoader.fromResource("/" + schemaLocation + ".json");
                JSON_SCHEMA_MAP.put(topic, jsonSchemaNode);
            } catch (IOException e) {
                LOGGER.error("*** Error: Exception while parsing '" + schemaLocation
                        + ".json file: " + e.getMessage());
                throw new RuntimeException("*** Error: Exception while parsing '" + schemaLocation
                        + ".json file: " + e.getMessage());
            }
        }
    }

    /**
     * Initialize the JsonSchemaManager.
     * @throws RuntimeException - Exeception if we cannot load schema data
     */
    public static void init() throws RuntimeException {
        Optional<InputStream> schemaListResourceStream =
                Optional.ofNullable(JsonSchemaManager.class.getResourceAsStream(schemaListPath));
        if (!schemaListResourceStream.isPresent()) {
            LOGGER.error("*** ERROR: '" + schemaListPath + "' can not be found in the 'resources' directory.");
            throw new RuntimeException("*** ERROR: '" + schemaListPath
                    + "' can not be found in the 'resources' directory.");
        }
        try {
            String schemaLocationStr = IOUtils.toString(schemaListResourceStream.get(), "UTF-8");
            Map<String, String> schemaLocations = Try.of(() -> decodeValue(schemaLocationStr,
                    new TypeReference<HashMap<String, String>>() {})).orElse(Maps.newHashMap());
            schemaLocations.forEach(JsonSchemaManager::addJsonSchemaLocationToMap);
        } catch (RuntimeException re) {
            // Re-throw
            throw re;
        } catch (IOException e) {
            LOGGER.error("*** ERROR: Exception while processing schema list':" + e.getMessage());
            throw new RuntimeException("*** ERROR: Exception while processing schema list':" + e.getMessage());
        }

        Optional<InputStream> schemaTopicMapStream =
                Optional.ofNullable(JsonSchemaManager.class.getResourceAsStream(schemaTopicMapPath));
        if (!schemaTopicMapStream.isPresent()) {
            LOGGER.error("*** ERROR: '" + schemaTopicMapPath + "' can not be found in the 'resources' directory.");
            throw new RuntimeException("*** ERROR: '" + schemaTopicMapPath
                    + "' can not be found in the 'resources' directory.");
        }

        try {
            String topicMapStr = IOUtils.toString(schemaTopicMapStream.get(), "UTF-8");
            topicMap = Try.of(() -> decodeValue(topicMapStr, new TypeReference<HashMap<String, String>>() {}))
                    .orElse(Maps.newHashMap());
        } catch (RuntimeException re) {
            // Re-throw
            throw re;
        } catch (IOException e) {
            LOGGER.error("*** ERROR: Exception while processing schema topic map':" + e.getMessage());
            throw new RuntimeException("*** ERROR: Exception while processing schema topic map':" + e.getMessage());
        }

        isInitialized = true;
    }

    /**
     * Get the topic name for the given class name.
     *
     * @param className - Class name
     * @return - Topic name
     */
    public static String getTopicFromClassName(String className) {
        if (!isInitialized) {
            init();
        }
        return topicMap.get(className);
    }

    private static <T> Stream<T> iteratorAsStream(Iterator<T> iter) {
        return StreamSupport.stream(((Iterable<T>) () -> iter).spliterator(), false);
    }

    /**
     * Validate the JSON input against the JSON schema.
     *
     * @param jsonInput      The JSON string to be validated
     * @param jsonSchemaType The name of the JSON schema
     * @throws ProcessingException      - Throws processing exception when validation fails.
     * @throws IOException              - Throws when cannot load json schema
     * @throws IllegalArgumentException - Throws when bad input given
     */
    public static void validateJson(String jsonInput, String jsonSchemaType)
            throws ProcessingException, IOException, IllegalArgumentException {

        if (jsonInput == null || jsonSchemaType == null || jsonSchemaType.isEmpty()) {
            throw new IllegalArgumentException("*** Error: Validation failed for jsonInput. Invalid input arguments.");
        } else {
            if (!isInitialized) {
                init();
            }

            JsonNode jsonInstanceNode = JsonLoader.fromString(jsonInput);
            JsonNode jsonSchemaNode = JSON_SCHEMA_MAP.get(jsonSchemaType);

            // If there is a message transport and it indicates an error condition.
            // Only validate the transport because the payload is unknown.
            if (!jsonInstanceNode.path("event-header").isMissingNode()) {
                JsonNode eventHeader = jsonInstanceNode.path("event-header");
                JsonNode isError = eventHeader.path("is-err");
                JsonNode largeMessage = eventHeader.path("lep");
                if (!isError.isMissingNode() && isError.asBoolean()) {
                    LOGGER.warn("Json Input is of an header error. Only validate header json.");
                    jsonInstanceNode = eventHeader;
                    jsonSchemaNode = JSON_SCHEMA_MAP.get("headers/event_header_v1");
                } else if (!largeMessage.isMissingNode() && !isEmpty(largeMessage.asText())) {
                    LOGGER.warn("Json Input is of a large message. Only validate header json.");
                    jsonInstanceNode = eventHeader;
                    jsonSchemaNode = JSON_SCHEMA_MAP.get("headers/event_header_v1");
                }
            }

            if (jsonSchemaNode == null) {
                String msg = String.format("Failed to validate JSON input for type '%s' with: %s",
                        jsonSchemaType, jsonInput);
                LOGGER.warn("*** Warning: " + msg);
                throw new IllegalArgumentException(msg);
            } else {
                ProcessingReport processingReport = validator.validate(jsonSchemaNode, jsonInstanceNode);

                if (processingReport == null || !processingReport.isSuccess()) {

                    LOGGER.warn("*** Warning: Validation failed for jsonInput: " + jsonInput);

                    if (processingReport != null) {
                        String errors = String.join(",",
                                iteratorAsStream(processingReport.iterator())
                                        .filter(msg -> msg.getLogLevel() == LogLevel.ERROR
                                                || msg.getLogLevel() == LogLevel.FATAL)
                                        .map(JsonSchemaManager::formatMessage)
                                        .collect(Collectors.toList()));

                        String errorMessage = "{\"validation-failed\": [" + errors + "]}";
                        LOGGER.error(errorMessage);
                        throw new ProcessingException(errorMessage);
                    } else {
                        LOGGER.error("Validator returned a null processing report. Unknown error.");
                        throw new ProcessingException("Validator returned a null processing report. Unknown error.");
                    }

                }
            }
        }
    }

    private static String formatMessage(ProcessingMessage message) {
        return "{" + String.join(", ",
                iteratorAsStream(message.asJson().fields())
                        .filter(entry -> !entry.getKey().toLowerCase().equals("required"))
                        .filter(entry -> !entry.getKey().toLowerCase().equals("domain"))
                        .filter(entry -> !entry.getKey().toLowerCase().equals("schema"))
                        .filter(entry -> !entry.getKey().toLowerCase().equals("ignored"))
                        .map(entry -> "\"" + entry.getKey() + "\":" + entry.getValue())
                        .collect(Collectors.toList()))
                + "}";
    }
}