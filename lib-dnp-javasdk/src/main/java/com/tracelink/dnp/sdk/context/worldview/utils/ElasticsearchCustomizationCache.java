package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.CUSTOM_ATTRIBUTE_PREFIX;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_23634_STRIP_OFF_NON_INDEXED_FIELDS;
import static com.tracelink.wv.utils.util.json.JsonAttributes.DATA;
import static com.tracelink.wv.utils.util.json.JsonAttributes.PROVIDER_NAME;
import static com.tracelink.wv.utils.util.schema.SubTypeUtils.EMPTY_STRING;

/**
 * The class is a cache of:
 * a. Elasticsearch mappings for an application: this includes the subtype
 * as well as the baseSchema mappings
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
 *
 * b. A Boolean cache which sets the value of the cache entry to true if providername is set for the subtype.
 * If the request made to this cache is for a BaseEntry - isProviderNameSetForSubtype is returned as false
 * - without storing it in the cache.
 * If the request made to this cache is for a Subtype Entry - Redis is queried and we return the actual name.
 *
 * For Traditional Subtype: isProviderNameSetForSubtype is false.
 * For Gen 2 Subtype: isProviderNameSetForSubtype is true.
 * Once a value for a subtype is set in the cache - it does not change in local cache - even if it changes in redis.
 * This is done with the expectation that - a subtype isn't supposed to keep changing itself between Traditional/Gen 2.
 */
public class ElasticsearchCustomizationCache {

    private static final ElasticsearchCustomizationCache INSTANCE = new ElasticsearchCustomizationCache();

    private final Map<String, ElasticSearchCacheEntry> esMappingAndMappingFieldsMap;

    private final Map<String, Boolean> mapOfSubTypePrimaryKeyBasedOnProviderName;

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes esMappingAndStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchCustomizationCache() {
        this.esMappingAndMappingFieldsMap = new ConcurrentHashMap<>();
        this.mapOfSubTypePrimaryKeyBasedOnProviderName = new ConcurrentHashMap<>();
    }

    /***
     * This provides a streamlined object for the consumers of this cache to get
     * both the ElasticsearchCacheEntry and the isProviderNamePresent cache,
     * so two different calls don't need to be made to this cache to get these details.
     */
    public class ElasticsearchCustomizationCacheBundledEntry {
        private ElasticSearchCacheEntry cacheEntry;
        private Boolean isProviderNameSetForSubtype;

        public ElasticSearchCacheEntry getCacheEntry() {
            return cacheEntry;
        }

        public Boolean isProviderNameSetForSubtype() {
            return isProviderNameSetForSubtype;
        }

        public ElasticsearchCustomizationCacheBundledEntry(ElasticSearchCacheEntry cacheEntry,
                                                           Boolean isProviderNameSetForSubtype) {
            this.cacheEntry = cacheEntry;
            this.isProviderNameSetForSubtype = isProviderNameSetForSubtype;
        }
    }

    public class ElasticSearchCacheEntry {
        private String esMapping;

        //The mappingFieldsSet contains the fields from the es mapping with
        //each pairing containing fieldName and the store value of the field(true and false both).
        private Set<Pair<String, Boolean>> mappingFieldsSet;

        public String getEsMapping() {
            return esMapping;
        }

        public Set<Pair<String, Boolean>> getMappingFieldsSet() {
            return mappingFieldsSet;
        }

        ElasticSearchCacheEntry(String esMapping, Set<Pair<String, Boolean>> mappingFieldsSet) {
            this.esMapping = esMapping;
            this.mappingFieldsSet = mappingFieldsSet;
        }

        /***
         * This acts as the default cache entry.
         */
        private ElasticSearchCacheEntry() {
            this.esMapping = new String();
            this.mappingFieldsSet = Set.of();
        }
    }

    /**
     * Returns a Maybe that emits a set of stored fields for a given schemaId, appName and subTypeName.
     * For Subtype: It queries Redis, fetches ES Mapping and on delta between the mapping in redis and
     * local cache, it pushes the mapping to Opensearch.
     * For BaseType: It queries local cache first, if entry isn't found, queries schema cache to load
     * local cache. This does not push the mapping to Opensearch at this point.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param schemaVersion schemaVersion sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param redisClient   Redis Client to query subtype mappings from SMDM Customization Table
     * @param indexType     The index type for which this ES request is being processed.
     * @param esRestCl      ES client to later push the mapping to opensearch.
     * @param dnpContextRx  dnpContextRx
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<ElasticSearchCacheEntry> getElasticsearchMappingCacheEntry(String appName,
                                                                                   String baseSchemaId,
                                                                                   Integer schemaVersion,
                                                                                   String subTypeName,
                                                                                   String solutionId,
                                                                                   ContextLogger contextLogger,
                                                                                   Single<TLRedisClient> redisClient,
                                                                                   ESIndexTypeEnum indexType,
                                                                                   RestHighLevelClient esRestCl,
                                                                                   DnpContextRx dnpContextRx) {
        return INSTANCE.getBaseOrSubTypeCacheEntryAndPushMappingToOS(appName, baseSchemaId, schemaVersion,
                subTypeName, solutionId, contextLogger, redisClient, indexType, esRestCl, dnpContextRx);
    }

    /**
     * Returns a Maybe that emits a set of stored fields for a given schemaId, appName and subTypeName.
     * For Subtype: It queries Redis, fetches ES Mapping and on delta between the mapping in redis and
     * local cache, it pushes the mapping to Opensearch.
     * For BaseType: It queries local cache first, if entry isn't found, queries schema cache to load
     * local cache. This does not push the mapping to Opensearch at this point.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param schemaVersion schemaVersion of the base schema
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param redisClient   Redis Client to query subtype mappings from SMDM Customization Table
     * @param indexType     The index type for which this ES request is being processed.
     * @param esRestCl      ES client to later push the mapping to opensearch.
     * @param dnpContextRx  dnpContextRx
     * @return Single that emits a set of stored fields for the given schemaId and appName
     */
    public static Maybe<ElasticsearchCustomizationCacheBundledEntry> getElasticsearchCustomizationEntry(String appName,
                                                                                   String baseSchemaId,
                                                                                   Integer schemaVersion,
                                                                                   String subTypeName,
                                                                                   String solutionId,
                                                                                   ContextLogger contextLogger,
                                                                                   Single<TLRedisClient> redisClient,
                                                                                   ESIndexTypeEnum indexType,
                                                                                   RestHighLevelClient esRestCl,
                                                                                   DnpContextRx dnpContextRx) {
        return INSTANCE.getCacheEntryAndPushMappingToOS(appName, baseSchemaId, schemaVersion,
                subTypeName, solutionId, contextLogger, redisClient, indexType, esRestCl, dnpContextRx);
    }

    /**
     * Check the local cache {@code INSTANCE.setOfSubTypePrimaryKeyBasedOnProviderName}
     * for presence of providerName for {@code subTypeName}.
     * If value is not found in local cache, we will check redis
     * and populate the local cache.
     *
     * @param appName       schemaId
     * @param baseSchemaId  baseSchemaId
     * @param subTypeName   subTypeName
     * @param solutionId    solutionId
     * @param contextLogger contextLogger
     * @param redisClient   redisClient
     * @param indexType     indexType
     * @param esClient      esClient
     * @param dnpContextRx dnpContextRx
     * @return emits boolean of provider presence for subtype
     */
    public static Boolean getOrPutProviderDetailsInLocalCache(String appName,
                                                              String baseSchemaId,
                                                              String subTypeName,
                                                              String solutionId,
                                                              ContextLogger contextLogger,
                                                              Single<TLRedisClient> redisClient,
                                                              ESIndexTypeEnum indexType,
                                                              RestHighLevelClient esClient,
                                                              DnpContextRx dnpContextRx) {
        if (!isABaseTypeRequest(subTypeName)) {
            return Maybe.just(INSTANCE.getSubTypeCacheKey(indexType, baseSchemaId, subTypeName))
                    .flatMap(cacheKey -> {
                        if (INSTANCE
                                .mapOfSubTypePrimaryKeyBasedOnProviderName
                                .containsKey(cacheKey)) {
                            return Maybe.just(INSTANCE
                                    .mapOfSubTypePrimaryKeyBasedOnProviderName
                                    .get(cacheKey));
                        }
                        boolean featureFlag = FeatureToggleClient
                                .check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS,
                                        false, dnpContextRx)
                                && FeatureToggleClient
                                .check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS
                                                + "_"
                                                + appName,
                                        true, dnpContextRx);
                        return INSTANCE
                                .getSubTypeCacheEntryPushMappingToOSOnDelta(appName, baseSchemaId,
                                        subTypeName, solutionId,
                                        contextLogger, redisClient,
                                        indexType, esClient, featureFlag)
                                .map(entry -> {
                                    if (INSTANCE
                                            .mapOfSubTypePrimaryKeyBasedOnProviderName
                                            .containsKey(cacheKey)) {
                                        return INSTANCE.mapOfSubTypePrimaryKeyBasedOnProviderName
                                                        .get(cacheKey);
                                    } else {
                                        //After loading the local cache from redis - if the subtype
                                        //is still not present locally - need to throw an error.
                                        throw new InternalServerErrorException(String.format("Something went wrong "
                                                + "while processing the providerName for this subtype: %s",
                                                subTypeName));
                                    }
                                });

                        //This function is called in nonRX code area - and because the redis call this function
                        // internally performs are RX, have used a blockingGet here.
                    }).blockingGet();
        } else {
            return false;
        }
    }


    /**
     * Returns a Single that emits the esMappingAndStoredFieldsMap map filled with Elasticsearch mappings.
     *
     * @param appName             The Name of the application
     * @param baseSchemaId        schemaId sent in the request
     * @param schemaVersion       version number of base schema
     * @param solutionId          solutionId from the application running on this kernel
     * @param subTypeName         Subtype sent in the request
     * @param contextLogger       Instance to log messages
     * @param rcl                 Redis Client to query subtype mappings from SMDM Customization Table.
     * @param indexType           The index type for which this ES request is being processed.
     * @param esClient ES client to later push the mapping to opensearch.
     * @param dnpContextRx dnpContextRx
     * @return Returns cached base and subtype mappings
     */
    public Maybe<ElasticSearchCacheEntry> getBaseOrSubTypeCacheEntryAndPushMappingToOS(String appName,
                                                                                       String baseSchemaId,
                                                                                       Integer schemaVersion,
                                                                                       String subTypeName,
                                                                                       String solutionId,
                                                                                       ContextLogger contextLogger,
                                                                                       Single<TLRedisClient> rcl,
                                                                                       ESIndexTypeEnum indexType,
                                                                                       RestHighLevelClient esClient,
                                                                                       DnpContextRx dnpContextRx) {
        boolean featureFlag = FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS, false,
                dnpContextRx) && FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS + "_" + appName,
                true, dnpContextRx);
        contextLogger.info("TL-64582 push mapping on request featureFlag: {}", featureFlag);
        if (isABaseTypeRequest(subTypeName)) {
            return getBaseTypeCacheEntry(appName, baseSchemaId,
                    schemaVersion, indexType, contextLogger, featureFlag);
        } else {
            return getSubTypeCacheEntryPushMappingToOSOnDelta(appName, baseSchemaId,
                    subTypeName, solutionId, contextLogger,
                    rcl, indexType, esClient, featureFlag);

        }
    }

    /***
     * Returns a Maybe that emits the mapping, fieldset, and the isProviderName details
     * for baseType or subType both
     * The isProviderNameSet allows us to decide if the subtype is a Gen1 or a Gen2 subtype.
     *
     * @param appName             The Name of the application
     * @param baseSchemaId        schemaId sent in the request
     * @param schemaVersion       version number of base schema
     * @param solutionId          solutionId from the application running on this kernel
     * @param subTypeName         Subtype sent in the request
     * @param cl       Instance to log messages
     * @param rcl                 Redis Client to query subtype mappings from SMDM Customization Table.
     * @param indexType           The index type for which this ES request is being processed.
     * @param es ES client to later push the mapping to opensearch.
     * @param ctx dnpContextRx
     * @return Returns cached base and subtype mappings
     */
    public Maybe<ElasticsearchCustomizationCacheBundledEntry> getCacheEntryAndPushMappingToOS(String appName,
                                                                                              String baseSchemaId,
                                                                                              Integer schemaVersion,
                                                                                              String subTypeName,
                                                                                              String solutionId,
                                                                                              ContextLogger cl,
                                                                                              Single<TLRedisClient> rcl,
                                                                                              ESIndexTypeEnum indexType,
                                                                                              RestHighLevelClient es,
                                                                                              DnpContextRx ctx) {
        return getBaseOrSubTypeCacheEntryAndPushMappingToOS(appName, baseSchemaId,
                schemaVersion, subTypeName, solutionId, cl, rcl, indexType, es, ctx)
                .map(entry -> {
                    if (isABaseTypeRequest(subTypeName)) {
                        return new ElasticsearchCustomizationCacheBundledEntry(entry,
                                false);
                    } else {
                        String subtypeCacheKey = getSubTypeCacheKey(indexType,
                                baseSchemaId,
                                subTypeName);
                        if (INSTANCE
                                .mapOfSubTypePrimaryKeyBasedOnProviderName
                                .containsKey(subtypeCacheKey)) {
                            return new ElasticsearchCustomizationCacheBundledEntry(entry,
                                    INSTANCE.mapOfSubTypePrimaryKeyBasedOnProviderName
                                            .get(getSubTypeCacheKey(indexType,
                                                            baseSchemaId,
                                                            subTypeName)));

                        } else {
                            throw new InternalServerErrorException(String.format("Something went wrong "
                                    + "while processing the providerName for this subtype: %s", subTypeName));
                        }
                    }
                });
    }

    private Maybe<ElasticSearchCacheEntry> getSubTypeCacheEntryPushMappingToOSOnDelta(String appName,
                                                                                      String baseSchemaId,
                                                                                      String subTypeName,
                                                                                      String solutionId,
                                                                                      ContextLogger contextLogger,
                                                                                      Single<TLRedisClient> rcl,
                                                                                      ESIndexTypeEnum indexType,
                                                                                      RestHighLevelClient esClient,
                                                                                      Boolean featureFlag) {
        if (StringUtils.isEmpty(solutionId)) {
            return Maybe.error(new BadRequestException("SolutionId is required to process subType requests"));
        }
        //1. Create the cache key to be used to query local cache
        String subTypeCacheKey = getSubTypeCacheKey(indexType, baseSchemaId, subTypeName);

        return SubTypeUtils
                .getSubTypeFromRedisWithSubTypeName(
                        baseSchemaId, subTypeName, solutionId, contextLogger, rcl)
                .doOnError(err -> {
                    contextLogger.error(String.format("OS_SUBTYPE: Experienced an exception "
                                    + "when querying redis for "
                                    + "solutionId: %s, baseSchemaId: %s, subTypeName: %s",
                            solutionId, subTypeName, baseSchemaId), err);
                })
                .flatMap(actionBatchGetSchemaDetailsSubTypesTypeDef -> {
                    try {
                        var isProviderNamePresentForSubType = JsonObject
                                        .fromJson(actionBatchGetSchemaDetailsSubTypesTypeDef
                                                .getModel())
                                .get()
                                .getJsonObject(DATA)
                                .containsKey(PROVIDER_NAME);

                        if (!INSTANCE
                                .mapOfSubTypePrimaryKeyBasedOnProviderName
                                .containsKey(subTypeCacheKey)) {
                            contextLogger.debug("OS_SUBTYPE: isProviderNamePresentForSubType: {} for CacheKey: {}",
                                    isProviderNamePresentForSubType, subTypeCacheKey);
                            //The providerName value isn't expected to keep changing in redis across requests.
                            //ie A subtype isn't expected to move between Gen 2 and Traditional realms
                            INSTANCE.mapOfSubTypePrimaryKeyBasedOnProviderName
                                    .put(subTypeCacheKey, isProviderNamePresentForSubType);

                        }
                    } catch (Exception e) {
                        //We don't want customer requests to be incorrectly interpreted(indexed/stripped off)
                        //if we experience an exception here. Better to fail the request.
                        contextLogger.error("OS_SUBTYPE: Error occurred when reading"
                                + " providerName for subtype {} from redis", subTypeName);
                        throw e;
                    }

                    var esMappingFromRedis = actionBatchGetSchemaDetailsSubTypesTypeDef.getMapping();
                    contextLogger.debug("OS_SUBTYPE: ES Mapping fetched from Redis is: {}", esMappingFromRedis);

                    ElasticSearchCacheEntry localCacheEntry =
                            esMappingAndMappingFieldsMap.getOrDefault(subTypeCacheKey, new ElasticSearchCacheEntry());
                    String esMappingFromRedisWithoutTopLevel = SchemasRepo.removeTopLevelFields(esMappingFromRedis);
                    String esMappingFromRedisWithBaseTypeAsRoot =
                            getEsSubtypeMappingWithBaseTypeAtRoot(esMappingFromRedisWithoutTopLevel,
                                    baseSchemaId, appName, subTypeName);
                    ElasticSearchCacheEntry redisCacheEntry =
                            this.parseESMapping(esMappingFromRedisWithBaseTypeAsRoot,
                                    contextLogger, featureFlag);

                    contextLogger.debug("OS_SUBTYPE: Redis Cache Entry ES Mapping after parsing"
                            + ": {}", redisCacheEntry.getEsMapping());

                    if (isDeltaDetected(redisCacheEntry.getEsMapping(),
                            localCacheEntry.getEsMapping())) {
                        contextLogger.debug("OS_SUBTYPE: Delta detected for subtype: {} between "
                                        + "the esMappingFromLocalCache: {} and esMappingFromRedis: {}",
                                subTypeName,
                                localCacheEntry.getEsMapping(),
                                redisCacheEntry.getEsMapping());

                        esMappingAndMappingFieldsMap.put(subTypeCacheKey, redisCacheEntry);
                        String esMapping = redisCacheEntry.getEsMapping();

                        if (esMapping != null) {
                            ObjectMapper mapper = Json.IMPL.getMapper();
                            try {
                                JsonNode root = mapper.readTree(esMapping);
                                JsonNode properties = root.get(BaseWorldviewClient.PROPERTIES_NODE);
                                if (properties != null) {
                                    if (!properties.get(baseSchemaId).isEmpty()) {
                                        contextLogger.debug("OS_SUBTYPE: Pushing the updated mapping to"
                                                        + " Opensearch for key {} and with mapping {} ",
                                                subTypeCacheKey, redisCacheEntry.getEsMapping());
                                        ElasticsearchUtils
                                                .makeMappingRequest(indexType, esMapping,
                                                        esClient, contextLogger);
                                    } else {
                                        contextLogger.debug("OS_SUBTYPE: Skipping pushing mapping for subtype: "
                                                + "{} as it does not have any custom properties", subTypeName);
                                    }
                                }
                            } catch (JsonProcessingException e) {
                                contextLogger.error("Error while parsing the ES Mapping. "
                                        + "The mapping is fetched from Redis.", e);
                                throw new RuntimeException("Error while parsing the ES Mapping", e);
                            }
                        }
                    } else {
                        contextLogger.debug("OS_SUBTYPE: No Delta Detected for subTypeName: {}",
                                subTypeName);
                    }
                    return finallyReturnSubtypeCacheEntry(subTypeCacheKey, contextLogger);
                })
                .doOnError(err -> {
                    contextLogger.error("OS_SUBTYPE: Error occurred when processing subtype request", err);
                    evictCacheEntryOnError(subTypeCacheKey, contextLogger);
                });
    }

    private String getEsSubtypeMappingWithBaseTypeAtRoot(String esSubTypeMappingWithSubTypeAtRoot,
                                                         String baseType,
                                                         String appName,
                                                         String subType) throws JsonProcessingException {
        ObjectMapper mapper = Json.IMPL.getMapper();
        JsonNode outputRoot = mapper.readTree(esSubTypeMappingWithSubTypeAtRoot);
        JsonNode outputProperties = outputRoot.get("properties");

        String subTypeNameToSearch = appName + ":" + subType;

        if (outputProperties.has(subTypeNameToSearch)) {
            ObjectNode objectNodeProperties = (ObjectNode) outputProperties;
            objectNodeProperties.put(baseType,
                    objectNodeProperties.get(subTypeNameToSearch));

            if (objectNodeProperties.has(baseType)) {
                objectNodeProperties.remove(subTypeNameToSearch);
            }
        }

        return outputRoot.toString();
    }


    private Maybe<ElasticSearchCacheEntry> getBaseTypeCacheEntry(String appName,
                                                                 String baseSchemaId,
                                                                 Integer schemaVersion,
                                                                 ESIndexTypeEnum indexType,
                                                                 ContextLogger contextLogger,
                                                                 Boolean featureFlag) {
        String baseTypeCacheKey = getBaseTypeCacheKey(indexType, baseSchemaId, schemaVersion);
        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {} where cache keyset is: {} ",
                baseTypeCacheKey, this.esMappingAndMappingFieldsMap.keySet());

        if (!esMappingAndMappingFieldsMap.isEmpty()
                && esMappingAndMappingFieldsMap.containsKey(baseTypeCacheKey)) {
            return Maybe.just(esMappingAndMappingFieldsMap.getOrDefault(baseTypeCacheKey,
                    new ElasticSearchCacheEntry()));
        }

        //3. Now that it doesnt exist in local cache, fall back and
        // fetch & load schema from schema repo into local cache.
        contextLogger.debug("OS_SUBTYPE: Key {} not found in local cache, "
                + "preparing to load elasticsearchmappingcache by querying schema cache", baseSchemaId);
        return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                        .getESMappingsWithSchemaInfo(appName))
                .map(esMappingEntry -> {
                    String cacheKeyForTheEntry
                            = getBaseTypeCacheKey(indexType,
                            esMappingEntry.getLeft(),
                            esMappingEntry.getMiddle());
                    return Pair.of(cacheKeyForTheEntry,
                            this.parseESMapping(esMappingEntry.getRight(),
                                    contextLogger, featureFlag));
                })
                .filter(pair -> StringUtils.isNotBlank(pair.getLeft())
                        && !esMappingAndMappingFieldsMap.containsKey(pair.getLeft()))
                .doOnNext(pair -> {
                    ElasticSearchCacheEntry baseEntry = pair.getRight();
                    contextLogger.debug("OS_SUBTYPE: Adding base type {} to ElasticSearchMappingCache"
                                    + " with stored field set: {} and mapping: {}",
                            pair.getLeft(), baseEntry.getMappingFieldsSet(), baseEntry.getEsMapping());
                    esMappingAndMappingFieldsMap.put(pair.getLeft(), baseEntry);
                })
                .ignoreElements()
                .andThen(Maybe.fromCallable(() -> {
                    contextLogger.debug("OS_SUBTYPE: Finally querying local cache now "
                                    + "with key: {} when cache keyset is: {}",
                            baseTypeCacheKey, this.esMappingAndMappingFieldsMap.keySet());
                    return esMappingAndMappingFieldsMap.getOrDefault(baseTypeCacheKey, new ElasticSearchCacheEntry());
                }));
    }


    private String getBaseTypeCacheKey(ESIndexTypeEnum indexType,
                                       String baseSchemaId,
                                       Integer schemaVersion) {
        return indexType.toString() + ":" + baseSchemaId + ":v" + schemaVersion;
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
        contextLogger.debug("OS_SUBTYPE: Finally querying local cache for subTypeKey: {} from cache, which currently"
                + " contains keyset: {}", subTypeKey, this.esMappingAndMappingFieldsMap.keySet());
        if (this.esMappingAndMappingFieldsMap.containsKey(subTypeKey)) {
            ElasticSearchCacheEntry foundEntry = this.esMappingAndMappingFieldsMap.get(subTypeKey);
            contextLogger.debug("OS_SUBTYPE: Entry found in cache for subTypeKey: {} "
                            + "with mappingFieldSet: {} and mapping: {}",
                    subTypeKey, foundEntry.getMappingFieldsSet(), foundEntry.getEsMapping());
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
    private static boolean isDeltaDetected(String esMappingFromRedis, String esMappingFromLocalCache) {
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
                INSTANCE.esMappingAndMappingFieldsMap.keySet());

        INSTANCE.esMappingAndMappingFieldsMap.remove(cacheKey);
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
     * @param contextLogger logger
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private ElasticSearchCacheEntry parseESMapping(String esMapping,
                                                   ContextLogger contextLogger,
                                                   Boolean featureFlag) {
        Triple<String, String, Set<Pair<String, Boolean>>> parsedESMapping = ElasticsearchUtils
                .parseESMapping(esMapping, contextLogger, featureFlag);
        contextLogger.info("Schema Name: {}, Modified ES Mapping: {}, Field Mapping: {}", parsedESMapping.getLeft(),
                parsedESMapping.getMiddle(), parsedESMapping.getRight());
        return new ElasticSearchCacheEntry(parsedESMapping.getMiddle(), parsedESMapping.getRight());
    }

    /**
     * Returns a Pair of schemaName and a cache entry containing the ES mapping and
     * the fields from the es mapping along with true/false indicating whether the store=true or
     * store=false in the Elasticsearch mapping.
     * The ES Mapping/Field Set this function outputs, it contains only custom attributes, and no base type attributes
     * This is because we do not trust Redis for the base type attributes.*
     *
     * @param esMapping Elasticsearch mapping for which to parse and retrieve stored fields
     * @return Pair of schemaName and Set of stored fields for the given Elasticsearch mapping
     */
    private ElasticSearchCacheEntry parseESMappingForSubtypeReturnOnlyCustAttr(String esMapping,
                                                                                             String subtypeName,
                                                                                             String baseSchemaId) {
        try {
            ObjectMapper mapper = Json.IMPL.getMapper();
            JsonNode root = mapper.readTree(esMapping);
            JsonNode properties = root.get("properties");

            String outputESMapping = new String(esMapping);
            JsonNode outputRoot = mapper.readTree(outputESMapping);
            JsonNode outputProperties = outputRoot.get("properties");

            String schemaName = null;
            Set<Pair<String, Boolean>> mappingFields = new HashSet<>();


            var fields = properties.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> currentNode = fields.next();
                if (currentNode.getValue().has("store")) {
                    if (!currentNode.getKey().contains("_" + subtypeName + "_")) {
                        ObjectNode objectNode = (ObjectNode) outputProperties;
                        objectNode.remove(currentNode.getKey());
                    } else {
                        mappingFields.add(Pair.of(currentNode.getKey(),
                                currentNode.getValue().get("store").asBoolean()));
                    }
                } else if (currentNode.getValue().has("properties")) {
                    schemaName = currentNode.getKey();
                    processNestedFieldForSubtype(currentNode.getKey(), currentNode.getValue(),
                            mappingFields, outputProperties.get(currentNode.getKey()), subtypeName, false);
                }
            }
            String finalMapping = outputRoot.toString();
            return new ElasticSearchCacheEntry(finalMapping, mappingFields);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error while parsing the ES Mapping", e);
        }
    }

    /**
     * Processes a nested field and adds the nested fields that are stored to the storedFields set.
     * This method drops the base or standard attributes(attributes which don't contain subtype name).
     * With the exception of CustomTypeDefs: CustomTypeDefs start with ext_, don't include subtypename
     * and we expect even standard (non custom) attributes in that type def to be retained(and not dropped).
     *
     * @param parentFieldName  The name of the parent field of the nested field being processed
     * @param parentFieldProps The JSON properties of the parent field of the nested field being processed
     *  @param mappingFields    mappingFields the set to which all the fields from the mapping will be added
     */
    private void processNestedFieldForSubtype(String parentFieldName, JsonNode parentFieldProps,
                                              Set<Pair<String, Boolean>> mappingFields,
                                              JsonNode outputParentFieldProps,
                                              String subtypeName,
                                              Boolean isParsingACustomTypeDef) throws JsonProcessingException {
        JsonNode nestedProps = parentFieldProps.get("properties");
        JsonNode outputNestedProps = outputParentFieldProps.get("properties");
        var fields = nestedProps.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> currentNode = fields.next();

            JsonNode nestedFieldProps = currentNode.getValue();
            String fieldName = currentNode.getKey();
            String currentNestedFieldName = parentFieldName + "." + fieldName;
            if (nestedFieldProps.has("store")) {
                if (!(currentNode.getKey().contains("_" + subtypeName + "_")
                        || currentNode.getKey().contains(subtypeName + "#"))
                        && !isParsingACustomTypeDef) {
                    ObjectNode outputNestedPropsON = (ObjectNode) outputNestedProps;
                    outputNestedPropsON.remove(currentNode.getKey());
                } else {
                    mappingFields.add(Pair.of(currentNestedFieldName,
                            nestedFieldProps.get("store").asBoolean()));
                }
            } else if (nestedFieldProps.has("type")
                    && nestedFieldProps.get("type").asText().equals("nested")) {
                processNestedFieldForSubtype(parentFieldName + "." + fieldName,
                        nestedFieldProps, mappingFields, outputNestedProps.get(fieldName),
                        subtypeName, isParsingACustomTypeDef
                                || fieldName.startsWith(CUSTOM_ATTRIBUTE_PREFIX));
                if (outputNestedProps.has(fieldName) && (!outputNestedProps.get(fieldName).has("properties")
                        || (outputNestedProps.get(fieldName).has("properties")
                        && outputNestedProps.get(fieldName).get("properties").isEmpty()))) {
                    ObjectNode outputNestedPropsON = (ObjectNode) outputNestedProps;
                    outputNestedPropsON.remove(fieldName);
                }
            } else if (nestedFieldProps.has("properties")) {
                processNestedFieldForSubtype(parentFieldName + "." + fieldName, nestedFieldProps,
                        mappingFields, outputNestedProps.get(fieldName),
                        subtypeName, isParsingACustomTypeDef
                                || fieldName.startsWith(CUSTOM_ATTRIBUTE_PREFIX));
                if (outputNestedProps.has(fieldName) && (!outputNestedProps.get(fieldName).has("properties")
                        || (outputNestedProps.get(fieldName).has("properties")
                        && outputNestedProps.get(fieldName).get("properties").isEmpty()))) {
                    ObjectNode outputNestedPropsON = (ObjectNode) outputNestedProps;
                    outputNestedPropsON.remove(fieldName);
                }
            }
        }
        if (outputParentFieldProps.has("properties")
                && outputParentFieldProps.get("properties").isEmpty()) {
            ObjectNode outputParentFieldPropsON = (ObjectNode) outputParentFieldProps;
            outputParentFieldPropsON.remove("properties");
        }
    }
}


