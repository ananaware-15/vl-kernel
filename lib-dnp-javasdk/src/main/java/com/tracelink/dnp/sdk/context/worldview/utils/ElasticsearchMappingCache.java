package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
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
import java.util.List;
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
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param redisClient Redis Client to query subtype mappings from SMDM Customization Table
     * @return Single that emits a set of stored fields for the given schemaId and appName
     * @throws BadRequestException when subTypeName is null and multiple subTypes are found on redis lookup
     */
    public static Maybe<Set<String>> getStoredFieldSet(String appName, String baseSchemaId,
                                                       String subTypeName, String solutionId,
                                                       ContextLogger contextLogger,
                                                       Single<TLRedisClient> redisClient) throws BadRequestException {
        String cacheKey = getLocalCacheKey(baseSchemaId, subTypeName);
        return INSTANCE.getBaseAndSubTypeESMappings(appName, baseSchemaId,
                        subTypeName, solutionId, contextLogger, redisClient)
                .map(schemaVsStoredFieldsMap -> schemaVsStoredFieldsMap
                        .getOrDefault(cacheKey, Pair.of(null, Set.of())).getRight())
                .toMaybe()
                .defaultIfEmpty(Collections.emptySet());
    }


    /**
     * Returns a Single that emits the esMappingAndStoredFieldsMap map filled with Elasticsearch mappings.
     * If the map is not empty, the cached value is returned. Otherwise, the Elasticsearch mappings are parsed and
     * cached in the map.*
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl Redis Client to query subtype mappings from SMDM Customization Table.
     * @return Returns cached base and subtype mappings
     * @throws BadRequestException when subTypeName is null and multiple subTypes are found on redis lookup
     */
    public Single<Map<String, Pair<String, Set<String>>>> getBaseAndSubTypeESMappings(String appName,
                                                                                      String baseSchemaId,
                                                                                      String subTypeName,
                                                                                      String solutionId,
                                                                                      ContextLogger contextLogger,
                                                                                      Single<TLRedisClient> rcl)
            throws BadRequestException {
        //1. Create the cache key to be used to query local cache
        String cacheKey = getLocalCacheKey(baseSchemaId, subTypeName);

        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {}", cacheKey);
        contextLogger.debug("OS_SUBTYPE: Localcache currently has keys: {}", esMappingAndStoredFieldsMap.keySet());


        //2. Check if key exists in Local Cache.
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
        // fetch & load schema from schema repo/redis into local cache.
        return Observable.fromIterable(queryBaseAndSubTypeMappings(appName,
                        baseSchemaId, subTypeName, solutionId, contextLogger, rcl))
                .map(this::parseESMapping)
                .filter(pair -> StringUtils.isNotBlank(pair.getLeft()))
                .doOnNext(pair -> {
                    //4. We now have a list of esmappings.
                    //4-a. These are all the baseSchema esmappings for this app:
                    //     In this case, for each baseSchema, the esmapping will be different and so will be the
                    //     name by which we put that mapping into local cache. So we use cacheKeyForPut to get a
                    //     different key for each entry (vs using cacheKey)
                    //4-b. This is a simpler case, where we get a subtype mapping:
                    //     In this case, we get a single subtype mapping which we store on the basis of the
                    //     cacheKey directly.

                    String cacheKeyForPut = cacheKey;
                    if (subTypeName != null && subTypeName.equals(EMPTY_STRING)) {
                        cacheKeyForPut = pair.getKey();
                    }

                    contextLogger.debug("OS_SUBTYPE: Mapping for cacheKey: {} "
                                    + "is now cached locally with value: {}",
                            cacheKeyForPut, pair.getRight());

                    esMappingAndStoredFieldsMap.put(cacheKeyForPut, pair.getRight());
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
     * @throws BadRequestException when subTypeName is null and multiple subTypes are found on redis lookup
     */
    private List<String> queryBaseAndSubTypeMappings(String appName,
                                                     String baseSchemaId,
                                                     String subTypeName,
                                                     String solutionId,
                                                     ContextLogger contextLogger,
                                                     Single<TLRedisClient> redisClient) throws BadRequestException {
        if ((subTypeName != null && subTypeName.equals(EMPTY_STRING))
                || (subTypeName == null && StringUtils.isEmpty(solutionId))) {
            // We fall back to base schema if subtype is an empty string.
            // OR if, subtype is null - we typically query redis - but in the case that we don't have solution id
            // as well, we again have to fall back to the base schema, because we can't query redis without it.
            contextLogger.info("OS_SUBTYPE: Querying base mappings For appName: {}, subTypeName value: {} "
                    + "with solutionId: {}", appName, subTypeName, solutionId);
            return SchemasRepo.getInstance(null, contextLogger)
                    .getESMappingsForApp(appName);
        } else {
            contextLogger.info("OS_SUBTYPE: Querying subtypes for subTypeName: {} "
                    + "and solutionId: {}", subTypeName, solutionId);
            return SubTypeUtils.getSubTypeMappingFromRedisWithSubTypeName(
                    baseSchemaId, subTypeName, solutionId, contextLogger, redisClient);
        }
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
