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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The class is a cache of Elasticsearch mappings for an application: this includes the subtype
 * as well as the baseSchema mappings.
 * The class provides methods to parse Elasticsearch mappings and store them in a map for efficient
 * retrieval of stored fields for a given schemaId.
 */
public class ElasticsearchMappingCache {

    public static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    //Key for this map is calculated by getLocalCacheKey method.
    private final Map<String, Pair<String, Set<String>>> esMappingAndStoredFieldsMap;
    private final TLRedisClientProvider redisClientProvider = TLRedisClientRegistry.getProvider();

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes esMappingAndStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchMappingCache() {
        this.esMappingAndStoredFieldsMap = new ConcurrentHashMap<>();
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
    public static Maybe<Set<String>> getStoredFieldSet(String appName, String baseSchemaId,
                                                       String subTypeName, String solutionId,
                                                       ContextLogger contextLogger) {
        String cacheKey = getLocalCacheKey(appName, baseSchemaId, subTypeName);
        return INSTANCE.cacheAndReturnBaseAndSubTypeESMappings(appName, baseSchemaId,
                        subTypeName, solutionId, contextLogger)
                .map(schemaVsStoredFieldsMap -> schemaVsStoredFieldsMap
                        .getOrDefault(cacheKey, Pair.of(null, Set.of())).getRight())
                .toMaybe()
                .defaultIfEmpty(Collections.emptySet());
    }


    /**
     * Returns a Single that emits the esMappingAndStoredFieldsMap map filled with Elasticsearch mappings.
     * If the map is not empty, the cached value is returned. Otherwise, the Elasticsearch mappings are parsed and
     * cached in the map.*
     * @param appName The Name of the application
     * @param baseSchemaId schemaId sent in the request
     * @param solutionId solutionId from the application running on this kernel
     * @param subTypeName Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @return Returns cached base and subtype mappings
     */
    public Single<Map<String, Pair<String, Set<String>>>> cacheAndReturnBaseAndSubTypeESMappings(String appName,
                                                                   String baseSchemaId,
                                                                   String subTypeName,
                                                                   String solutionId,
                                                                   ContextLogger contextLogger) {
        //1. Create the cache key to be used to query local cache
        String cacheKey = getLocalCacheKey(appName, baseSchemaId, subTypeName);

        contextLogger.debug("OSM_SUBTYPE: Querying local cache for key: {}", cacheKey);
        contextLogger.debug("OSM_SUBTYPE: Localcache currently has keys: {}", esMappingAndStoredFieldsMap.keySet());
        //2. Check if key exists in Local Cache.
        if (!esMappingAndStoredFieldsMap.isEmpty()
                && esMappingAndStoredFieldsMap.containsKey(cacheKey)) {
            contextLogger.debug("OSM_SUBTYPE: Found key: {} in local cache with mapping: {} and storedFields: {} ",
                    cacheKey, esMappingAndStoredFieldsMap.get(cacheKey).getLeft(),
                    esMappingAndStoredFieldsMap.get(cacheKey).getRight());
            return Single.just(esMappingAndStoredFieldsMap);
        }

        contextLogger.debug("OSM_SUBTYPE: Mapping/StoredFieldSet not found in local cache, querying backend "
                + "with baseSchemaId: {}, subTypeName: {}, solutionId: {}", baseSchemaId, subTypeName, solutionId);
        //3. Now that it doesnt exist in local cache, fall back and
        // fetch & load schema from schema repo/redis into local cache.
        return Observable.fromIterable(queryBaseAndSubTypeMappingsInSchemaCacheOrRedis(appName,
                        baseSchemaId, subTypeName, solutionId, contextLogger))
                .map(this::parseESMapping)
                .filter(pair -> StringUtils.isNotBlank(cacheKey)
                        && !esMappingAndStoredFieldsMap.containsKey(cacheKey))
                .doOnNext(pair -> {
                    contextLogger.debug("OSM_SUBTYPE: Mapping for cacheKey: {} "
                            + "is now cached locally with value: {} and storedFields: {}",
                            cacheKey, pair.getRight(), pair.getLeft());
                    esMappingAndStoredFieldsMap.put(cacheKey, pair.getRight());
                })
                .ignoreElements()
                .andThen(Single.just(esMappingAndStoredFieldsMap));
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
    private List<String> queryBaseAndSubTypeMappingsInSchemaCacheOrRedis(String appName,
                                                                             String baseSchemaId,
                                                                             String subTypeName,
                                                                             String solutionId,
                                                                             ContextLogger contextLogger) {
        if ((subTypeName != null && subTypeName.equals(SubTypeUtils.EMPTY_STRING))
                || (subTypeName == null && StringUtils.isEmpty(solutionId))) {
            // We fall back to base schema if subtype is an empty string.
            // OR if, subtype is null - we typically query redis - but in the case that we don't have solution id
            // as well, we again have to fall back to the base schema, because we can't query redis without it.
            contextLogger.info("OSM_SUBTYPE: Subtype value is: {} "
                    + "with solutionId: {} querying base schema", subTypeName, solutionId);
            return SchemasRepo.getInstance(null, contextLogger)
                    .getESMappingsForApp(appName);
        } else {
            List<String> subTypesFoundInRedis = new ArrayList<>();
            SubTypeUtils.getSubTypeMappingFromRedisWithSubTypeName(
                    redisClientProvider.getClient().blockingGet(),
                    baseSchemaId, subTypeName, solutionId, contextLogger).map(s -> subTypesFoundInRedis.add(s));
            return subTypesFoundInRedis;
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
        if (subTypeName == null) {
            return baseSchemaId + ":" + SubTypeUtils.NULL_STRING;
        } else if (subTypeName.equals(SubTypeUtils.EMPTY_STRING)) {
            return baseSchemaId;
        } else {
            return appName + ":" + subTypeName;
        }
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    public Pair<String, Pair<String, Set<String>>> parseESMapping(String esMapping) {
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
            return Pair.of(schemaName, Pair.of(esMapping, storedFields));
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
