package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * The class is a cache of Elasticsearch mappings for an application.
 * The class provides methods to parse Elasticsearch mappings and store them in a map for efficient
 * retrieval of indexed fields for a given schemaId.
 */
public class ElasticsearchMappingCache {

    private static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    private final Map<String, Set<String>> schemaVsIndexedFieldsMap;

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes schemaVsIndexedFieldsMap with an empty HashMap.
     */
    private ElasticsearchMappingCache() {
        this.schemaVsIndexedFieldsMap = new HashMap<>();
    }

    /**
     * Returns a Single that emits a set of indexed fields for a given schemaId and appName.
     *
     * @param schemaId      The schema for which indexed fields are to be retrieved
     * @param appName       The name of the application
     * @param contextLogger ContextLogger instance to log messages
     * @return Single that emits a set of indexed fields for the given schemaId and appName
     */
    public static Maybe<Set<String>> getIndexedFieldSet(String schemaId, String appName, ContextLogger contextLogger) {
        return INSTANCE.parseAndCacheESMapping(null, appName, schemaId, contextLogger)
                .map(schemaVsIndexedFieldsMap -> schemaVsIndexedFieldsMap.getOrDefault(schemaId, Set.of()))
                .filter(indexedFieldsSet -> indexedFieldsSet != null)
                .flatMap(Maybe::just)
                .defaultIfEmpty(Collections.emptySet());
    }



    /**
     * Returns a Single that emits the schemaVsIndexedFieldsMap map filled with Elasticsearch mappings.
     * If the map is not empty, the cached value is returned. Otherwise, the Elasticsearch mappings are parsed and
     * cached in the map.
     *
     * @param vertx         Vertx instance
     * @param appName       The Name of the application
     * @param contextLogger Instance to log messages
     * @return Single that emits the schemaVsIndexedFieldsMap map filled with Elasticsearch mappings
     */
    private Single<Map<String, Set<String>>> parseAndCacheESMapping(Vertx vertx, String appName, String schemaId,
                                                                    ContextLogger contextLogger) {
        if (!schemaVsIndexedFieldsMap.isEmpty() && schemaVsIndexedFieldsMap.containsKey(schemaId)) {
            return Single.just(schemaVsIndexedFieldsMap);
        }

        return Observable.fromIterable(SchemasRepo.getInstance(vertx, contextLogger)
                        .getESMappingsForApp(appName))
                .map(this::parseESMapping)
                .filter(pair -> !pair.getLeft().isBlank() && !schemaVsIndexedFieldsMap.containsKey(pair.getLeft()))
                .doOnNext(pair -> schemaVsIndexedFieldsMap.put(pair.getLeft(), pair.getRight()))
                .ignoreElements()
                .andThen(Single.just(schemaVsIndexedFieldsMap));
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve indexed fields
     * @return Pair of schemaName and Set of indexed fields for the given Elasticsearch mapping
     */
    private Pair<String, Set<String>> parseESMapping(String esMapping) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode root = mapper.readTree(esMapping);
            JsonNode properties = root.get("properties");

            String schemaName = null;
            Set<String> indexedFields = new HashSet<>();

            Iterator<String> fieldNames = properties.fieldNames();
            while (fieldNames.hasNext()) {
                String fieldName = fieldNames.next();
                JsonNode fieldProps = properties.get(fieldName);
                if (fieldProps.has("store") && fieldProps.get("store").asBoolean()) {
                    if (!fieldProps.has("index") || (fieldProps.has("index") && fieldProps.get("index").asBoolean())) {
                        indexedFields.add(fieldName);
                    }
                } else if (fieldProps.has("properties")) {
                    schemaName = fieldName;
                    processNestedField(fieldName, fieldProps, indexedFields);
                }
            }

            return Pair.of(schemaName, indexedFields);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Processes a nested field and adds the nested fields that are indexed to the indexedFields set.
     *
     * @param parentFieldName  The name of the parent field of the nested field being processed
     * @param parentFieldProps The JSON properties of the parent field of the nested field being processed
     * @param indexedFields    IndexedFields the set to which indexed fields will be added
     */
    private void processNestedField(String parentFieldName, JsonNode parentFieldProps, Set<String> indexedFields) {
        JsonNode nestedProps = parentFieldProps.get("properties");
        Iterator<String> nestedFieldNames = nestedProps.fieldNames();
        while (nestedFieldNames.hasNext()) {
            String nestedFieldName = nestedFieldNames.next();
            JsonNode nestedFieldProps = nestedProps.get(nestedFieldName);
            if (nestedFieldProps.has("store") && nestedFieldProps.get("store").asBoolean()) {
                // Index property is optional and if it doesn't exist then considering it as index = true
                if (!nestedFieldProps.has("index")
                        || (nestedFieldProps.has("index") && nestedFieldProps.get("index").asBoolean())) {
                    indexedFields.add(parentFieldName + "." + nestedFieldName);
                }
            } else if (nestedFieldProps.has("type") && nestedFieldProps.get("type").asText().equals("nested")) {
                processNestedField(parentFieldName + "." + nestedFieldName, nestedFieldProps, indexedFields);
            } else if (nestedFieldProps.has("properties")) {
                processNestedField(parentFieldName + "." + nestedFieldName, nestedFieldProps, indexedFields);
            }
        }
    }

}
