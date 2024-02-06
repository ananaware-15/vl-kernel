package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.wv.utils.util.schema.SubTypeUtils.EMPTY_STRING;

/**
 * The class is a cache of Elasticsearch mappings for an application: this includes the subtype
 * as well as the baseSchema mappings.
 * The class provides methods to parse Elasticsearch mappings and store them in a map for efficient
 * retrieval of stored fields for a given schemaId.
 * A. When subTypeName passed in a request is null ->
 * (to handle: the next request that again comes with null subtype in request)*
 * key of the cache entry is: baseSchemaId:NULL
 * value of the cache entry is: subType mapping
 * B. When subTypeName passed in the request is not null ->
 * B-1. If subTypeName passed in the request is empty string ->
 * key of the cache entry is: baseSchemaId.
 * value of the cache entry is: base mapping
 * B-2. If subTypeName is a valid string ->
 * (to handle: multiple baseSchemaIds can have the same subTypeName)*
 * key of the cache entry is: baseSchemaId:subTypeName
 * value of the cache entry is: subType mapping
 * This class assumes that the cache will exist for a single app so key doesn't include the appName.
 */
public class ElasticsearchMappingCache {

    public static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    private final Map<String, ElasticSearchCacheEntry> esMappingAndStoredFieldsMap;

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes esMappingAndStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchMappingCache() {
        this.esMappingAndStoredFieldsMap = new ConcurrentHashMap<>();
    }

    public class ElasticSearchCacheEntry {
        private String esMapping;
        private Set<String> storedFieldsSet;

        public String getEsMapping() {
            return esMapping;
        }

        public Set<String> getStoredFieldsSet() {
            return storedFieldsSet;
        }

        private ElasticSearchCacheEntry(String esMapping, Set<String> storedFieldsSet) {
            this.esMapping = esMapping;
            this.storedFieldsSet = storedFieldsSet;
        }

        /***
         * This acts as the default cache entry.
         */
        private ElasticSearchCacheEntry() {
            this.esMapping = new String();
            this.storedFieldsSet = Set.of();
        }
    }

    /**
     * Returns a Single that emits a set of stored fields for a given schemaId, appName and subTypeName.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param redisClient   Redis Client to query subtype mappings from SMDM Customization Table
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<ElasticSearchCacheEntry> getElasticsearchMappingCacheEntry(String appName, String baseSchemaId,
                                                                                   String subTypeName, String solutionId,
                                                                                   ContextLogger contextLogger,
                                                                                   Single<TLRedisClient> redisClient,
                                                                                   ESIndexTypeEnum indexType) {
        return INSTANCE.getBaseOrSubTypeCacheEntry(appName, baseSchemaId,
                subTypeName, solutionId, contextLogger, redisClient, indexType);
    }


    /**
     * Returns a Single that emits the esMappingAndStoredFieldsMap map filled with Elasticsearch mappings.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl           Redis Client to query subtype mappings from SMDM Customization Table.
     * @return Returns cached base and subtype mappings
     */
    public Maybe<ElasticSearchCacheEntry> getBaseOrSubTypeCacheEntry(String appName,
                                                                     String baseSchemaId,
                                                                     String subTypeName,
                                                                     String solutionId,
                                                                     ContextLogger contextLogger,
                                                                     Single<TLRedisClient> rcl,
                                                                     ESIndexTypeEnum indexType) {

        //TODO: add validation to send error if solutionid is null/empty.

        return getBaseTypeCacheEntry(appName, baseSchemaId, contextLogger)
                .flatMap(baseTypeCacheEntry -> {
                    if (isABaseTypeRequest(subTypeName)) {
                        return Maybe.just(baseTypeCacheEntry);
                    } else {
                        return getSubTypeCacheEntry(appName, baseSchemaId,
                                subTypeName, solutionId, contextLogger,
                                rcl, indexType, baseTypeCacheEntry);
                    }
                });
    }

    private Maybe<ElasticSearchCacheEntry> getSubTypeCacheEntry(String appName,
                                                                String baseSchemaId,
                                                                String subTypeName,
                                                                String solutionId,
                                                                ContextLogger contextLogger,
                                                                Single<TLRedisClient> rcl,
                                                                ESIndexTypeEnum indexType,
                                                                ElasticSearchCacheEntry baseTypeCacheEntry) {
        //1. Create the cache key to be used to query local cache
        String subTypeCacheKey = getSubTypeCacheKey(baseSchemaId, subTypeName);

        return SubTypeUtils.getSubTypeMappingFromRedisWithSubTypeName(
                        baseSchemaId, subTypeName, solutionId, contextLogger, rcl)
                .doOnError(err -> {
                    contextLogger.error(String.format("OS_SUBTYPE: Experienced an exception when querying redis for "
                            + "solutionId: %s, baseSchemaId: %s, subTypeName: %s", solutionId, subTypeName, baseSchemaId), err);
                    if (err instanceof KeyNotFoundException) {
                        //Either the solution/baseSchemaId/subTypename does not exist in redis
                        //Probably means the user might have deleted it.
                        //We consider redis as the source of truth and evict our local cache.
                        evictCacheEntry(subTypeCacheKey, contextLogger);
                    }
                })
                .map(esMappingFromRedis -> {
                    contextLogger.debug("OS_SUBTYPE: ES Mapping fetched from Redis is: {}", esMappingFromRedis);

                    ElasticSearchCacheEntry localCacheEntry =
                            esMappingAndStoredFieldsMap.getOrDefault(subTypeCacheKey, new ElasticSearchCacheEntry());
                    String esMappingFromRedisWithOnlySubtypeCustomAttributes =
                            this.getCustomAttributeMappingFromSubtypeMapping(appName, baseSchemaId,
                                    subTypeName, esMappingFromRedis);

                    return Pair.of(esMappingFromRedisWithOnlySubtypeCustomAttributes, localCacheEntry.esMapping);
                }).flatMap(pair -> {
                    String esSubTypeMappingRedisOnlyCustAttr = pair.getLeft();
                    String esSubTypeMappingLocalCacheOnlyCustAttr = pair.getRight();

                    //s1: base: properties: s1.c1.
                    //not included: base, s2
                    if (isDeltaDetected(esSubTypeMappingRedisOnlyCustAttr, esSubTypeMappingLocalCacheOnlyCustAttr)) {
                        contextLogger.info("OS_SUBTYPE: Delta detected between the redis and local cache entry");
                        ElasticSearchCacheEntry newCacheEntry =
                                this.parseESMapping(esSubTypeMappingRedisOnlyCustAttr).getRight();
                        newCacheEntry.getStoredFieldsSet().addAll(baseTypeCacheEntry.getStoredFieldsSet());

                        esMappingAndStoredFieldsMap.put(subTypeCacheKey, newCacheEntry);
                        contextLogger.debug("OS_SUBTYPE: Pushing the updated mapping to Opensearch for key {} and with mapping {} ",
                                subTypeCacheKey, newCacheEntry.esMapping);
                        contextLogger.debug("OS_SUBTYPE: Stored field set decided: {}", newCacheEntry.getStoredFieldsSet());

//                        ElasticsearchUtils
//                                .makeMappingRequest(indexType, newCacheEntry.esMapping, null, contextLogger);
                    } else {
                        contextLogger.debug("OS_SUBTYPE: No Delta Detected for subTypeName: {}",
                                subTypeName);
                    }
                    return finallyReturnCacheEntry(subTypeCacheKey, contextLogger);
                });
    }


    private Maybe<ElasticSearchCacheEntry> getBaseTypeCacheEntry(String appName, String baseSchemaId, ContextLogger contextLogger) {
        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {}", baseSchemaId);

        if (!esMappingAndStoredFieldsMap.isEmpty()
                && esMappingAndStoredFieldsMap.containsKey(baseSchemaId)) {
            return finallyReturnCacheEntry(baseSchemaId, contextLogger);
        }

        //3. Now that it doesnt exist in local cache, fall back and
        // fetch & load schema from schema repo into local cache.
        return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                        .getESMappingsForApp(appName))
                .map(this::parseESMapping)
                .filter(pair -> StringUtils.isNotBlank(pair.getLeft())
                        && !esMappingAndStoredFieldsMap.containsKey(pair.getLeft()))
                .doOnNext(pair -> esMappingAndStoredFieldsMap
                        .put(pair.getLeft(), pair.getRight()))
                .ignoreElements()
                .andThen(finallyReturnCacheEntry(baseSchemaId, contextLogger));
    }


    private JsonObject getJsonObjectFromJsonString(String jsonString) {
        JsonObject jsonObject = JsonParser.parseString(jsonString)
                .getAsJsonObject();
        return jsonObject.getAsJsonObject("properties");
    }

    private String getCustomAttributeMappingFromSubtypeMapping(String appName, String baseTypeName,
                                                               String subTypeName, String subtypeMapping) {
        //TODO OS_SUBTYPE: handle nested fields.
        String esSubTypeMappingWithoutTopLevelFields
                = SchemasRepo.removeTopLevelFields(subtypeMapping);
        JsonObject subtypeMappingJsonObject = this.getJsonObjectFromJsonString(esSubTypeMappingWithoutTopLevelFields);

        JsonObject newJsonObject = new JsonObject();

        subtypeMappingJsonObject
                .getAsJsonObject(appName + ":" + subTypeName)
                .getAsJsonObject("properties").entrySet().stream().forEach(field -> {
            //if the field contains subtypeName, then its a custom field. Else it belongs to the base mapping.
            if (field.getKey() != null && field.getKey().contains(subTypeName)) {
                newJsonObject.add(field.getKey(), field.getValue());
            }
        });
        JsonObject addProperties = new JsonObject();
        addProperties.add("properties", newJsonObject);

        JsonObject newBaseTypeObj = new JsonObject();
        newBaseTypeObj.add(baseTypeName, addProperties);

        JsonObject rootProperties = new JsonObject();
        rootProperties.add("properties", newBaseTypeObj);

        return rootProperties.toString();
    }


    /***
     * This is an internal method - meant to finally return a value from cache or return default if cache doesnt have it
     * @param cacheKey cacheKey to fetch from cache instance.
     * @param contextLogger to log the keyset before returning the value.
     * @return returns the value of the key from the cache instance.
     */
    private Maybe<ElasticSearchCacheEntry> finallyReturnCacheEntry(String cacheKey, ContextLogger contextLogger) {
        contextLogger.debug("Finally querying local cache for cacheKey: {} which currently" +
                " contains keyset: {}", cacheKey, this.esMappingAndStoredFieldsMap.keySet());
        if (this.esMappingAndStoredFieldsMap.containsKey(cacheKey)) {
            contextLogger.debug("Entry found in cache for cacheKey: {}", cacheKey);
            return Maybe.just(this.esMappingAndStoredFieldsMap.get(cacheKey));
        }
        return Maybe.error(new BadRequestException("Please check the baseSchemaId or subtype passed in the request"));
    }


    /***
     * Checks if there is any difference between the mapping stored in redis vs the mapping in local cache.
     * @param esMappingFromRedis The mapping we fetched from redis.
     * @param esMappingFromLocalCache The mapping we fetched from local cache.
     * @return True if there is delta, False if there is no delta.
     */
    private static Boolean isDeltaDetected(String esMappingFromRedis, String esMappingFromLocalCache) {
        return !esMappingFromRedis.equals(esMappingFromLocalCache);
    }

    /***
     * This means some operation was performed by the user which removed the subtype/solution from redis.
     * Since redis is our source of truth, we remove the key from local cache as well.
     * @param cacheKey cacheKey that should be evited from cache.
     * @param contextLogger logger instance.
     */
    private static void evictCacheEntry(String cacheKey, ContextLogger contextLogger) {
        contextLogger.debug("OS_SUBTYPE: Evicting the cacheKey {}"
                + " from local cache (if it exists) ", cacheKey);
        INSTANCE.esMappingAndStoredFieldsMap.remove(cacheKey);
    }


    /**
     * Checks if we need to query base type mappings or goto redis to fetch subtype mappings.
     *
     * @param subTypeName subtype sent in the request.
     * @return Returns true if we need to depend on base type mappings.
     */
    public static Boolean isABaseTypeRequest(String subTypeName) {
        if ((subTypeName == null) ||
                (subTypeName != null &&
                        subTypeName.equals(EMPTY_STRING))) {
            return true;
        }
        return false;
    }

    /**
     * Defines the key for local cache
     *
     * @param baseSchemaId schemaId sent in the request
     * @param subTypeName  Subtype sent in the request
     * @return Returns the key used to cache the mapping locally
     */
    private static String getSubTypeCacheKey(String baseSchemaId, String subTypeName) {
        return baseSchemaId + ":" + subTypeName;
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private Pair<String, ElasticSearchCacheEntry> parseESMapping(String esMapping) {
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
            return Pair.of(schemaName, new ElasticSearchCacheEntry(esMapping, storedFields));
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error while parsing the ES Mapping", e);
        }
    }

    /**
     * Processes a nested field and adds the nested fields that are stored to the storedFields set.
     *
     * @param parentFieldName  The name of the parent field of the nested field being processed
     * @param parentFieldProps The JSON properties of the parent field of the nested field being processed
     * @param storedFields     StoredFields the set to which stored fields will be added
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


