package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The class is a cache of Elasticsearch mappings for an application.
 * The class provides methods to parse Elasticsearch mappings and store them in a map for efficient
 * retrieval of stored fields for a given schemaId.
 */
public class ElasticsearchMappingCache {

    public static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    private final Map<String, Set<String>> schemaVsStoredFieldsMap;
    private final TLRedisClientProvider redisClientProvider = TLRedisClientRegistry.getProvider();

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
     * @param appName The Name of the application
     * @param baseSchemaId schemaId sent in the request
     * @param solutionId solutionId from the application running on this kernel
     * @param subTypeName Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<Set<String>> getStoredFieldSet(String baseSchemaId, String appName,
                                                       String subTypeName, String solutionId,
                                                       ContextLogger contextLogger) {
        String cacheKey = getLocalCacheKey(appName, baseSchemaId, subTypeName);
        return INSTANCE.cacheAndReturnBaseAndSubTypeESMappings(appName, baseSchemaId,
                        subTypeName, solutionId, contextLogger)
                .map(schemaVsStoredFieldsMap -> schemaVsStoredFieldsMap.getOrDefault(cacheKey, Set.of()))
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
     * Returns a Single that emits the schemaVsStoredFieldsMap map filled with Elasticsearch mappings.
     * If the map is not empty, the cached value is returned. Otherwise, the Elasticsearch mappings are parsed and
     * cached in the map.*
     * @param appName The Name of the application
     * @param baseSchemaId schemaId sent in the request
     * @param solutionId solutionId from the application running on this kernel
     * @param subTypeName Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @return Returns cached base and subtype mappings
     */
    public Single<Map<String, Set<String>>> cacheAndReturnBaseAndSubTypeESMappings(String appName,
                                                                   String baseSchemaId,
                                                                   String solutionId,
                                                                   String subTypeName,
                                                                   ContextLogger contextLogger) {
        //1. Create the cache key to be used to query local cache
        String cacheKey = getLocalCacheKey(appName, baseSchemaId, subTypeName);

        contextLogger.debug("OSM_SUBTYPE: Querying local cache for key: {}", cacheKey);
        contextLogger.debug("OSM_SUBTYPE: Localcache currently has keys: {}", schemaVsStoredFieldsMap.keySet());
        //2. Check if key exists in Local Cache.
        if (!schemaVsStoredFieldsMap.isEmpty()
                && schemaVsStoredFieldsMap.containsKey(cacheKey)) {
            contextLogger.debug("OSM_SUBTYPE: Found key: {} in local cache", cacheKey);
            return Single.just(schemaVsStoredFieldsMap);
        }

        contextLogger.debug("OSM_SUBTYPE: Mapping/StoredFieldSet not found in local cache, querying backend "
                + "with baseSchemaId: {}, subTypeName: {}, solutionId: {}", baseSchemaId, subTypeName, solutionId);
        //3. Now that it doesnt exist in local cache, fall back and
        // fetch & load schema from schema repo/redis into local cache.
        return Observable.fromIterable(queryBaseAndSubTypeMappingsSchemaCacheOrRedis(appName,
                        baseSchemaId, solutionId, subTypeName, contextLogger))
                .map(mapping -> {
                    contextLogger.debug("esMapping: {}", mapping);
                    return this.parseESMapping(mapping);
                })
                .filter(pair -> StringUtils.isNotBlank(cacheKey)
                        && !schemaVsStoredFieldsMap.containsKey(cacheKey))
                .doOnNext(pair -> schemaVsStoredFieldsMap.put(cacheKey, pair.getRight()))
                .ignoreElements()
                .andThen(Single.just(schemaVsStoredFieldsMap));
    }

    /***
     * Method to query the schema repo for base mappings and redis for subtype mappings.
     * @param appName The Name of the application
     * @param baseSchemaId schemaId sent in the request
     * @param solutionId solutionId from the application running on this kernel
     * @param subTypeName Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @return returns base or subtype es mappings
     */
    private List<String> queryBaseAndSubTypeMappingsSchemaCacheOrRedis(String appName,
                                                     String baseSchemaId,
                                                     String solutionId,
                                                     String subTypeName,
                                                     ContextLogger contextLogger) {
        if (subTypeName.equals(SubTypeUtils.EMPTY_STRING)) {
            contextLogger.info("OSM_SUBTYPE: Subtype value in request was empty string, querying base schema");
            return SchemasRepo.getInstance(null, contextLogger)
                    .getESMappingsForApp(appName);
        } else {
            return List.of(SubTypeUtils.getSubTypeMappingFromRedisWithSubTypeName(
                    redisClientProvider.getClient().blockingGet(),
                    solutionId, baseSchemaId, subTypeName, contextLogger).blockingGet());
        }
    }

    /**
     * Defines the key for local cache
     * @param appName The Name of the application
     * @param baseSchemaId schemaId sent in the request
     * @param subTypeName Subtype sent in the request
     * @return Returns the key used to cache the mapping locally
     */
    private static String getLocalCacheKey(String appName, String baseSchemaId, String subTypeName) {
        if (subTypeName.equals("")) {
            return baseSchemaId;
        } else if (subTypeName == null) {
            return baseSchemaId + SubTypeUtils.NULL_STRING;
        } else {
            return appName + subTypeName;
        }
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    public Pair<String, Set<String>> parseESMapping(String esMapping) {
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
