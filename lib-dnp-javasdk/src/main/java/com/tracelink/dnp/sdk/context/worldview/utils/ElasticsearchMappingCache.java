package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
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
import org.elasticsearch.client.RestHighLevelClient;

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
 * We consider it as a request for baseType.
 * key of the cache entry is: baseSchemaId.
 * value of the cache entry is: base mapping
 * B. When subTypeName passed in the request is not null ->
 * B-1. If subTypeName passed in the request is empty string ->
 * key of the cache entry is: baseSchemaId.
 * value of the cache entry is: base mapping
 * B-2. If subTypeName is a valid string ->
 * key of the cache entry is: baseSchemaId:subTypeName
 * value of the cache entry is: subType mapping
 * This class assumes that the cache will exist for a single app so key doesn't include the appName.
 */
public class ElasticsearchMappingCache {

    public static final ElasticsearchMappingCache INSTANCE = new ElasticsearchMappingCache();

    private static RestHighLevelClient restESClient;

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
     * @param indexType The index type for which this ES request is being processed.
     * @param esRestCl ES client to later push the mapping to opensearch.
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<ElasticSearchCacheEntry> getElasticsearchMappingCacheEntry(String appName,
                                                                                   String baseSchemaId,
                                                                                   String subTypeName,
                                                                                   String solutionId,
                                                                                   ContextLogger contextLogger,
                                                                                   Single<TLRedisClient> redisClient,
                                                                                   ESIndexTypeEnum indexType,
                                                                                   RestHighLevelClient esRestCl) {
        return INSTANCE.getBaseOrSubTypeCacheEntry(appName, baseSchemaId,
                subTypeName, solutionId, contextLogger, redisClient, indexType, esRestCl);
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
     * @param indexType The index type for which this ES request is being processed.
     * @param restHighLevelClient ES client to later push the mapping to opensearch.
     * @return Returns cached base and subtype mappings
     */
    public Maybe<ElasticSearchCacheEntry> getBaseOrSubTypeCacheEntry(String appName,
                                                                     String baseSchemaId,
                                                                     String subTypeName,
                                                                     String solutionId,
                                                                     ContextLogger contextLogger,
                                                                     Single<TLRedisClient> rcl,
                                                                     ESIndexTypeEnum indexType,
                                                                     RestHighLevelClient restHighLevelClient) {
        return getBaseTypeCacheEntry(appName, baseSchemaId, subTypeName,
                indexType, contextLogger)
                .flatMap(baseTypeCacheEntry -> {
                    if (isABaseTypeRequest(subTypeName)) {
                        return Maybe.just(baseTypeCacheEntry);
                    } else {
                        return getSubTypeCacheEntry(appName, baseSchemaId,
                                subTypeName, solutionId, contextLogger,
                                rcl, indexType, baseTypeCacheEntry, restHighLevelClient);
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
                                                                ElasticSearchCacheEntry baseTypeCacheEntry,
                                                                RestHighLevelClient restHighLevelClient) {
        if (StringUtils.isEmpty(solutionId)) {
            return Maybe.error(new BadRequestException("SolutionId is required to process subType requests"));
        }
        //1. Create the cache key to be used to query local cache
        String subTypeCacheKey = getSubTypeCacheKey(indexType, baseSchemaId, subTypeName);

        return SubTypeUtils
                .getSubTypeMappingFromRedisWithSubTypeName(
                        baseSchemaId, subTypeName, solutionId, contextLogger, rcl)
                .doOnError(err -> {
                    contextLogger.error(String.format("OS_SUBTYPE: Experienced an exception "
                                    + "when querying redis for "
                                    + "solutionId: %s, baseSchemaId: %s, subTypeName: %s",
                            solutionId, subTypeName, baseSchemaId), err);
                })
                .map(esMappingFromRedis -> {
                    contextLogger.debug("OS_SUBTYPE: ES Mapping fetched from Redis is: {}", esMappingFromRedis);

                    ElasticSearchCacheEntry localCacheEntry =
                            esMappingAndStoredFieldsMap.getOrDefault(subTypeCacheKey, new ElasticSearchCacheEntry());
                    String esMappingFromRedisWithOnlySubtypeCustomAttributes =
                            this.getCustomAttributeMappingFromSubtypeMapping(appName,
                                    baseSchemaId,
                                    subTypeName,
                                    esMappingFromRedis);

                    return Pair.of(esMappingFromRedisWithOnlySubtypeCustomAttributes,
                            localCacheEntry.esMapping);
                }).flatMap(pair -> {
                    String esSubTypeMappingRedisOnlyCustAttr = pair.getLeft();
                    String esSubTypeMappingLocalCacheOnlyCustAttr = pair.getRight();

                    if (isDeltaDetected(esSubTypeMappingRedisOnlyCustAttr,
                            esSubTypeMappingLocalCacheOnlyCustAttr)) {
                        contextLogger.info("OS_SUBTYPE: Delta detected for subtype: {} between "
                                        + "the esMappingFromLocalCache: {} and esMappingFromRedis: {}",
                                subTypeName,
                                esSubTypeMappingLocalCacheOnlyCustAttr,
                                esSubTypeMappingRedisOnlyCustAttr);


                        ElasticSearchCacheEntry newCacheEntry =
                                this.parseESMapping(esSubTypeMappingRedisOnlyCustAttr,
                                        subTypeName).getRight();

                        //The stored field set for a subtype should contain not only the custom attributes,
                        //but also the base type store=true fields
                        newCacheEntry
                                .storedFieldsSet
                                .addAll(baseTypeCacheEntry
                                        .getStoredFieldsSet());

                        esMappingAndStoredFieldsMap.put(subTypeCacheKey, newCacheEntry);
                        contextLogger.debug("OS_SUBTYPE: Pushing the updated mapping to"
                                        + " Opensearch for key {} and with mapping {} ",
                                subTypeCacheKey, newCacheEntry.getEsMapping());

                        contextLogger.debug("OS_SUBTYPE: Stored Field Set for subtype: {} is: {}",
                                subTypeCacheKey, newCacheEntry.getStoredFieldsSet());

                        ElasticsearchUtils
                                .makeMappingRequest(indexType, newCacheEntry.esMapping,
                                        restHighLevelClient, contextLogger);
                    } else {
                        contextLogger.debug("OS_SUBTYPE: No Delta Detected for subTypeName: {}",
                                subTypeName);
                    }
                    return finallyReturnSubtypeCacheEntry(subTypeCacheKey, contextLogger);
                })
                .doOnError(err -> {
                    contextLogger.error("Error occurred when processing subtype request", err);
                    evictCacheEntryOnError(subTypeCacheKey, contextLogger);
                });
    }


    private Maybe<ElasticSearchCacheEntry> getBaseTypeCacheEntry(String appName, String baseSchemaId,
                                                                 String subtypeName,
                                                                 ESIndexTypeEnum indexType,
                                                                 ContextLogger contextLogger) {
        String baseTypeCacheKey = getBaseTypeCacheKey(indexType, baseSchemaId);
        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {} where cache keyset is: {} ",
                baseTypeCacheKey, this.esMappingAndStoredFieldsMap.keySet());

        if (!esMappingAndStoredFieldsMap.isEmpty()
                && esMappingAndStoredFieldsMap.containsKey(baseTypeCacheKey)) {
            return Maybe.just(esMappingAndStoredFieldsMap.getOrDefault(baseTypeCacheKey,
                    new ElasticSearchCacheEntry()));
        }

        //3. Now that it doesnt exist in local cache, fall back and
        // fetch & load schema from schema repo into local cache.
        contextLogger.debug("OS_SUBTYPE: Key {} not found in local cache, "
                + "preparing to load elasticsearchmappingcache by querying schema cache", baseSchemaId);
        return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                        .getESMappingsForApp(appName))
                .map(esMapping -> this.parseESMapping(esMapping, subtypeName))
                .filter(pair -> StringUtils.isNotBlank(pair.getLeft())
                        && !esMappingAndStoredFieldsMap.containsKey(pair.getLeft()))
                .doOnNext(pair -> {
                    ElasticSearchCacheEntry baseEntry = pair.getRight();
                    contextLogger.info("Adding base type {} to ElasticSearchMappingCache"
                                    + " with stored field set: {} and mapping: {}",
                            pair.getLeft(), baseEntry.getStoredFieldsSet(), baseEntry.getEsMapping());
                    esMappingAndStoredFieldsMap
                            .put(getBaseTypeCacheKey(indexType, pair.getLeft()), baseEntry);
                })
                .ignoreElements()
                .andThen(Maybe.fromCallable(() -> {
                    contextLogger.debug("Finally querying local cache now with key: {} when cache keyset is: {}",
                            baseTypeCacheKey, this.esMappingAndStoredFieldsMap.keySet());
                    return esMappingAndStoredFieldsMap.getOrDefault(baseTypeCacheKey, new ElasticSearchCacheEntry());
                }));
    }


    private JsonObject getJsonObjectFromJsonString(String jsonString) {
        JsonObject jsonObject = JsonParser.parseString(jsonString)
                .getAsJsonObject();
        return jsonObject.getAsJsonObject("properties");
    }

    private String getCustomAttributeMappingFromSubtypeMapping(String appName, String baseTypeName,
                                                               String subTypeName, String subtypeMapping) {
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


    private String getBaseTypeCacheKey(ESIndexTypeEnum indexType, String baseSchemaId) {
        return indexType.toString() + ":" + baseSchemaId;
    }

    private String getSubTypeCacheKey(ESIndexTypeEnum indexType, String baseSchemaId, String subTypeName) {
        return indexType.toString() + ":" + baseSchemaId + ":" + subTypeName;
    }


    /***
     * This is an internal method - meant to finally return a value from cache or return error if cache doesnt have it
     * @param subTypeKey cacheKey to fetch from cache instance.
     * @param contextLogger to log the keyset before returning the value.
     * @return returns the value of the key from the cache instance.
     */
    private Maybe<ElasticSearchCacheEntry> finallyReturnSubtypeCacheEntry(String subTypeKey,
                                                                          ContextLogger contextLogger) {
        contextLogger.debug("Finally querying local cache for subTypeKey: {} from cache, which currently"
                + " contains keyset: {}", subTypeKey, this.esMappingAndStoredFieldsMap.keySet());
        if (this.esMappingAndStoredFieldsMap.containsKey(subTypeKey)) {
            ElasticSearchCacheEntry foundEntry = this.esMappingAndStoredFieldsMap.get(subTypeKey);
            contextLogger.debug("Entry found in cache for subTypeKey: {} with storedFieldSet: {} and mapping: {}",
                    subTypeKey, foundEntry.getStoredFieldsSet(), foundEntry.getEsMapping());
            return Maybe.just(foundEntry);
        }
        return Maybe.error(new BadRequestException("Please check the subType passed in the request"));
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
    private static void evictCacheEntryOnError(String cacheKey, ContextLogger contextLogger) {
        contextLogger.warn("OS_SUBTYPE: Attempting to evict the cacheKey {}"
                        + " from local cache with keyset: {} ", cacheKey,
                INSTANCE.esMappingAndStoredFieldsMap.keySet());

        INSTANCE.esMappingAndStoredFieldsMap.remove(cacheKey);
    }


    /**
     * Checks if we need to query base type mappings or goto redis to fetch subtype mappings.
     *
     * @param subTypeName subtype sent in the request.
     * @return Returns true if we need to depend on base type mappings.
     */
    public static Boolean isABaseTypeRequest(String subTypeName) {
        if ((subTypeName == null)
                || (subTypeName != null
                && subTypeName.equals(EMPTY_STRING))) {
            return true;
        }
        return false;
    }

    /**
     * Returns a Pair of schemaName and Set of indexed fields for a given Elasticsearch mapping.
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private Pair<String, ElasticSearchCacheEntry> parseESMapping(String esMapping, String subtypeName) {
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
                    if(isABaseTypeRequest(subtypeName)){
                        storedFields.add(fieldName);
                    } else {
                        String customAttrName =
                                getOnlyTrailingCustomAttributeName(fieldName, subtypeName);
                        storedFields.add(customAttrName);
                    }
                } else if (fieldProps.has("properties")) {
                    schemaName = fieldName;
                    processNestedField(fieldName, fieldProps, storedFields, subtypeName);
                }
            }
            return Pair.of(schemaName, new ElasticSearchCacheEntry(esMapping, storedFields));
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error while parsing the ES Mapping", e);
        }
    }

    private String getOnlyTrailingCustomAttributeName(String customAttrFromMapping, String subtypeName) {
        if (StringUtils.isNotEmpty(customAttrFromMapping) &&
                StringUtils.isNotEmpty(subtypeName) &&
                customAttrFromMapping.contains(subtypeName + "_")) {
            return customAttrFromMapping.split(subtypeName + "_")[1];
        } else {
            //TODO: Probably need to throw an exception from here
            // rather than have incorrect mapping in OS.
            return customAttrFromMapping;
        }
    }

    /**
     * Processes a nested field and adds the nested fields that are stored to the storedFields set.
     *
     * @param parentFieldName  The name of the parent field of the nested field being processed
     * @param parentFieldProps The JSON properties of the parent field of the nested field being processed
     * @param storedFields     StoredFields the set to which stored fields will be added
     */
    private void processNestedField(String parentFieldName, JsonNode parentFieldProps,
                                    Set<String> storedFields, String subtypeName) {
        JsonNode nestedProps = parentFieldProps.get("properties");
        Iterator<String> nestedFieldNames = nestedProps.fieldNames();
        while (nestedFieldNames.hasNext()) {
            String nestedFieldName = nestedFieldNames.next();
            JsonNode nestedFieldProps = nestedProps.get(nestedFieldName);
            if (nestedFieldProps.has("store") && nestedFieldProps.get("store").asBoolean()) {
                if(isABaseTypeRequest(subtypeName)){
                    storedFields.add(parentFieldName + "." + nestedFieldName);
                } else {
                    String customAttrName =
                            getOnlyTrailingCustomAttributeName(nestedFieldName, subtypeName);
                    storedFields.add(parentFieldName + "." + customAttrName);
                }
            } else if (nestedFieldProps.has("type") && nestedFieldProps.get("type").asText().equals("nested")) {
                processNestedField(parentFieldName + "." + nestedFieldName,
                        nestedFieldProps, storedFields, subtypeName);
            } else if (nestedFieldProps.has("properties")) {
                processNestedField(parentFieldName + "." + nestedFieldName,
                        nestedFieldProps, storedFields, subtypeName);
            }
        }
    }

}


