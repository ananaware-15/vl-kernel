package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The class is a cache of Elasticsearch mappings for an application.
 * The class provides methods to parse Elasticsearch mappings and store them in a map for efficient
 * retrieval of stored fields for a given schemaId.
 */
public class ElasticsearchMappingCache {

    private static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    private final Map<String, Set<String>> schemaVsStoredFieldsMap;

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes schemaVsStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchMappingCache() {
        this.schemaVsStoredFieldsMap = new ConcurrentHashMap<>();
    }

    /**
     * Returns a Single that emits a set of stored fields for a given schemaId and appName.
     *
     * @param schemaId      The schema for which stored fields are to be retrieved
     * @param appName       The name of the application
     * @param contextLogger ContextLogger instance to log messages
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<Set<String>> getStoredFieldSet(String schemaId, String appName, ContextLogger contextLogger) {
        return INSTANCE.parseAndCacheESMapping(appName, schemaId, contextLogger)
                .map(schemaVsStoredFieldsMap -> schemaVsStoredFieldsMap.getOrDefault(schemaId, Set.of()))
                .toMaybe()
                .defaultIfEmpty(Collections.emptySet());
    }


    /**
     * Returns a Single that emits the schemaVsStoredFieldsMap map filled with Elasticsearch mappings.
     * If the map is not empty, the cached value is returned. Otherwise, the Elasticsearch mappings are parsed and
     * cached in the map.
     *
     * @param appName       The Name of the application
     * @param contextLogger Instance to log messages
     * @return Single that emits the schemaVsStoredFieldsMap map filled with Elasticsearch mappings
     */
    private Single<Map<String, Set<String>>> parseAndCacheESMapping(String appName, String schemaId,
                                                                    ContextLogger contextLogger) {
        if (!schemaVsStoredFieldsMap.isEmpty() && schemaVsStoredFieldsMap.containsKey(schemaId)) {
            return Single.just(schemaVsStoredFieldsMap);
        }

        return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                        .getESMappingsForApp(appName))
                .map(this::parseESMapping)
                .filter(pair -> StringUtils.isNotBlank(pair.getLeft())
                        && !schemaVsStoredFieldsMap.containsKey(pair.getLeft()))
                .doOnNext(pair -> schemaVsStoredFieldsMap.put(pair.getLeft(), pair.getRight()))
                .ignoreElements()
                .andThen(Single.just(schemaVsStoredFieldsMap));
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private Pair<String, Set<String>> parseESMapping(String esMapping) {
        try {
            ObjectMapper mapper = Json.IMPL.getMapper();
            JsonNode root = mapper.readTree(esMapping);
            JsonNode properties = root.get("properties");

            String schemaName = null;
            Set<String> storedFields = new HashSet<>();

            Iterator<String> fieldNames = properties.fieldNames();
            while (fieldNames.hasNext()) {
                String fieldName = fieldNames.next();
                JsonNode fieldProps = properties.get(fieldName);
                if (fieldProps.has("store") && fieldProps.get("store").asBoolean()) {
                    storedFields.add(fieldName);
                } else if (fieldProps.has("properties")) {
                    schemaName = fieldName;
                    processNestedField(fieldName, fieldProps, storedFields);
                }
            }
            return Pair.of(schemaName, storedFields);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error while parsing the ES Mapping",e);
        }
    }

    /**
     * Processes a nested field and adds the nested fields that are stored to the storedFields set.
     *
     * @param parentFieldName  The name of the parent field of the nested field being processed
     * @param parentFieldProps The JSON properties of the parent field of the nested field being processed
     * @param storedFields    StoredFields the set to which stored fields will be added
     */
    private void processNestedField(String parentFieldName, JsonNode parentFieldProps, Set<String> storedFields) {
        JsonNode nestedProps = parentFieldProps.get("properties");
        Iterator<String> nestedFieldNames = nestedProps.fieldNames();
        while (nestedFieldNames.hasNext()) {
            String nestedFieldName = nestedFieldNames.next();
            JsonNode nestedFieldProps = nestedProps.get(nestedFieldName);
            if (nestedFieldProps.has("store") && nestedFieldProps.get("store").asBoolean()) {
                storedFields.add(parentFieldName + "." + nestedFieldName);
            } else if (nestedFieldProps.has("type") && nestedFieldProps.get("type").asText().equals("nested")) {
                processNestedField(parentFieldName + "." + nestedFieldName, nestedFieldProps, storedFields);
            } else if (nestedFieldProps.has("properties")) {
                processNestedField(parentFieldName + "." + nestedFieldName, nestedFieldProps, storedFields);
            }
        }
    }

}
