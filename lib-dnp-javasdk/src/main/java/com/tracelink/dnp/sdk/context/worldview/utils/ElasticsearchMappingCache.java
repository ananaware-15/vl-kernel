package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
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

    //Key for this map is calculated by getLocalCacheKey method.
    private final Map<String, Pair<String, Set<String>>> esMappingAndStoredFieldsMap;

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes esMappingAndStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchMappingCache() {
        this.esMappingAndStoredFieldsMap = new ConcurrentHashMap<>();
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
    public static Maybe<Set<String>> getStoredFieldSet(String appName, String baseSchemaId,
                                                       String subTypeName, String solutionId,
                                                       ContextLogger contextLogger,
                                                       Single<TLRedisClient> redisClient) {
        String cacheKey = getLocalCacheKey(baseSchemaId, subTypeName);
        return INSTANCE.getBaseAndSubTypeCacheValue(appName, baseSchemaId,
                        subTypeName, solutionId, contextLogger, redisClient)
                .map(schemaVsStoredFieldsMap -> schemaVsStoredFieldsMap
                        .getOrDefault(cacheKey, Pair.of(new String(), Set.of())).getRight())
                .toMaybe()
                .defaultIfEmpty(returnBaseStoredFieldIfRedisLookupWasEmpty(baseSchemaId, subTypeName));
    }

    /***
     * Typically if subTypeName is null or a non-empty string, we fall back to redis.
     * But if redis returns no results - probably because subtype wasnt defined for this base schema,
     * We fallback to the base type stored field set or worst case -> empty set.
     * @param baseSchemaId Base Schema Id.
     * @param subTypeName Sub Type Name.
     * @return StoredFieldSet for base schema id stored in cache.
     */
    private static Set<String> returnBaseStoredFieldIfRedisLookupWasEmpty(String baseSchemaId,
                                                                          String subTypeName) {
        if (subTypeName == null) {
            return INSTANCE
                    .esMappingAndStoredFieldsMap
                    .getOrDefault(baseSchemaId, Pair.of(new String(), Set.of())).getRight();
        }
        return Collections.emptySet();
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
    public Single<Map<String, Pair<String, Set<String>>>> getBaseAndSubTypeCacheValue(String appName,
                                                                                      String baseSchemaId,
                                                                                      String subTypeName,
                                                                                      String solutionId,
                                                                                      ContextLogger contextLogger,
                                                                                      Single<TLRedisClient> rcl) {
        //1. Create the cache key to be used to query local cache
        String cacheKey = getLocalCacheKey(baseSchemaId, subTypeName);


        if (isABaseTypeRequest(subTypeName, solutionId)) {
            //2. If the request is for baseType, we first check local cache then fall back to the source
            // If the item doesnt exist in local cache.
            contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {}", cacheKey);
            contextLogger.debug("OS_SUBTYPE: Localcache currently has keys: {}", esMappingAndStoredFieldsMap.keySet());

            if (!esMappingAndStoredFieldsMap.isEmpty()
                    && esMappingAndStoredFieldsMap.containsKey(cacheKey)) {
                contextLogger.debug("OS_SUBTYPE: Found key: {} in local cache with mapping: {} and storedFields: {} ",
                        cacheKey, esMappingAndStoredFieldsMap.get(cacheKey).getLeft(),
                        esMappingAndStoredFieldsMap.get(cacheKey).getRight());
                return Single.just(esMappingAndStoredFieldsMap);
            }
            contextLogger.debug("OS_SUBTYPE: Mapping/StoredFieldSet not found in local cache, querying backend "
                    + "with baseSchemaId: {}, subTypeName: {}, solutionId: {}", baseSchemaId, subTypeName, solutionId);

            //3. Now that it doesnt exist in local cache, fall back and
            // fetch & load schema from schema repo into local cache.
            return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                            .getESMappingsForApp(appName))
                    .map(this::parseESMapping)
                    .filter(pair -> StringUtils.isNotBlank(pair.getLeft())
                            && !esMappingAndStoredFieldsMap.containsKey(pair.getLeft()))
                    .doOnNext(pair -> esMappingAndStoredFieldsMap.put(pair.getLeft(), pair.getRight()))
                    .ignoreElements()
                    .andThen(Single.just(esMappingAndStoredFieldsMap));
        } else {
            //3. In case of subtype, we first fetch from redis.
            //Then compare with the local cache and update it if delta.
            return SubTypeUtils.getSubTypeMappingFromRedisWithSubTypeName(
                            baseSchemaId, subTypeName, solutionId, contextLogger, rcl)
                    .onErrorResumeNext(err -> {
                        contextLogger.error("OS_SUBTYPE: Experienced An Exception when querying redis for "
                                + "subTypeName {} and baseSchemaId {}", subTypeName, baseSchemaId, err);
                        if (err instanceof KeyNotFoundException) {
                            //Either the solution/baseSchemaId/subTypename does not exist in redis
                            //Probably means the user might have deleted it.
                            //We consider redis as the source of truth and evict our local cache.
                            evictCacheEntry(cacheKey, contextLogger);
                            return Maybe.empty();
                        } else {
                            //If multiple subtypes are found in redis for null subTypeName,
                            // we pass the exception downstream.
                            return Maybe.error(err);
                        }
                    })
                    .map(esMappingFromRedis -> {
                        contextLogger.debug("OS_SUBTYPE: ES Mapping fetched from Redis is: {}", esMappingFromRedis);

                        Pair<String, Set<String>> localCacheEntry =
                                esMappingAndStoredFieldsMap.getOrDefault(cacheKey, Pair.of(new String(), Set.of()));
                        return Pair.of(esMappingFromRedis, localCacheEntry.getLeft());
                        //Send this Pair ahead to perform delta calculation
                    })
                    .map(pair -> {
                        if (isDeltaDetected(pair.getLeft(), pair.getRight())) {
                            contextLogger.debug("OS_SUBTYPE: Delta detected between the redis and local cache entry");
                            Pair<String, Pair<String, Set<String>>> newRedisEntry = this.parseESMapping(pair.getLeft());
                            contextLogger.debug("OS_SUBTYPE: Updating/Adding local cache key {} with value: {}",
                                    cacheKey, newRedisEntry.getRight());
                            esMappingAndStoredFieldsMap.put(cacheKey, newRedisEntry.getRight());
                        } else {
                            contextLogger.debug("OS_SUBTYPE: No Delta Detected for subTypeName: {}",
                                    subTypeName);
                        }
                        contextLogger.debug("OS_SUBTYPE: Returning cache instance with keys: {}",
                                esMappingAndStoredFieldsMap.keySet());
                        return esMappingAndStoredFieldsMap;
                    })
                    .switchIfEmpty(Maybe.just(esMappingAndStoredFieldsMap))
                    .toSingle();
        }

    }

    /***
     * Checks if there is any difference between the mapping stored in redis vs the mapping in local cache.
     * @param redisMapping The mapping we fetched from redis.
     * @param localCacheMapping The mapping we fetched from local cache.
     * @return True if there is delta, False if there is no delta.
     */
    private static Boolean isDeltaDetected(String redisMapping, String localCacheMapping) {
        return !redisMapping.equals(localCacheMapping);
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
     * @param solutionId solution id detected by kernel
     * @return Returns true if we need to depend on base type mappings.
     */
    public static Boolean isABaseTypeRequest(String subTypeName, String solutionId) {
        if ((subTypeName != null && subTypeName.equals(EMPTY_STRING))
                || (subTypeName == null && StringUtils.isEmpty(solutionId))) {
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
    private static String getLocalCacheKey(String baseSchemaId, String subTypeName) {
        if (subTypeName == null) {
            //this key stores the subtype mapping.
            return baseSchemaId + ":" + SubTypeUtils.NULL_STRING;
        } else if (subTypeName.equals(EMPTY_STRING)) {
            //this key stores the base mapping.
            return baseSchemaId;
        } else {
            //this key stores the subtype mapping.
            return baseSchemaId + ":" + subTypeName;
        }
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private Pair<String, Pair<String, Set<String>>> parseESMapping(String esMapping) {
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
