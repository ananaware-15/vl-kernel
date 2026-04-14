package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalCause;
import com.google.common.cache.RemovalNotification;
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
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.util.schema.SchemaUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.opensearch.client.RestHighLevelClient;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.context.worldview.utils.QueryStringQueryToDSLConverter.FieldDataTypeMapping;
import static com.tracelink.dnp.sdk.context.worldview.utils.QueryStringQueryToDSLConverter.FieldDataTypeProvider;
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
    private final Cache<String, ElasticSearchCacheEntry> esMappingAndMappingFieldsMap;
    private final Map<String, ElasticSearchCacheEntry> esBaseMappingMap;
    private final Map<String, Boolean> mapOfSubTypePrimaryKeyBasedOnProviderName;

    private static ContextLogger staticLogger = DnpLoggerFactory
            .builder().createLogger(ElasticsearchCustomizationCache.class);

    /**
     * Private constructor to ensure the singleton pattern for the ElasticsearchMappingCache.
     * Initializes esMappingAndStoredFieldsMap with an empty HashMap.
     */
    private ElasticsearchCustomizationCache() {
        this.esMappingAndMappingFieldsMap = CacheBuilder.newBuilder()
                .expireAfterWrite(5, TimeUnit.MINUTES) // Expire after 5 minutes
                .build();
        this.esBaseMappingMap = new ConcurrentHashMap<>();
        this.mapOfSubTypePrimaryKeyBasedOnProviderName = new ConcurrentHashMap<>();
    }

    private void onCacheRemoval(RemovalNotification<String, ElasticSearchCacheEntry> notification) {
        if (notification.getCause() == RemovalCause.EXPIRED) {
            staticLogger.debug("Cache entry expired and removed: {}" + notification.getKey());
        }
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
        // This schema will need to be moved to ClientSchemaManager for cleaner separation between schema and mapping.
        private String esSchema;
        private FieldDataTypeProvider fieldDataTypeProvider;

        //The mappingFieldsSet contains the fields from the es mapping with
        //each pairing containing fieldName and the store value of the field(true and false both).
        private Set<Pair<String, Boolean>> mappingFieldsSet;

        public String getEsMapping() {
            return esMapping;
        }

        public String getEsSchema() {
            return esSchema;
        }

        public void setEsSchema(String esSchema) {
            this.esSchema = esSchema;
        }

        public Set<Pair<String, Boolean>> getMappingFieldsSet() {
            return mappingFieldsSet;
        }

        public FieldDataTypeProvider getFieldDataTypesProvider() {
            return fieldDataTypeProvider;
        }

        ElasticSearchCacheEntry(String esMapping,
                                Set<Pair<String, Boolean>> mappingFieldsSet,
                                Map<String, String> fieldTypes) {
            this.esMapping = esMapping;
            this.mappingFieldsSet = mappingFieldsSet;
            fieldDataTypeProvider = new FieldDataTypeMapping(fieldTypes);
        }

        /***
         * This acts as the default cache entry.
         */
        private ElasticSearchCacheEntry() {
            this.esMapping = new String();
            this.esSchema = new String();
            this.mappingFieldsSet = Set.of();
            fieldDataTypeProvider = new FieldDataTypeMapping();
        }
    }

    /**
     * Returns a Maybe that emits a set of stored fields for a given schemaId, appName and subTypeName.
     * For Subtype: It queries Redis, fetches ES Mapping and on delta between the mapping in redis and
     * local cache, it pushes the mapping to Opensearch.
     * For BaseType: It queries local cache first, if entry isn't found, queries schema cache to load
     * local cache. This does not push the mapping to Opensearch at this point.
     *
     * @param appName             The Name of the application
     * @param baseSchemaId        schemaId sent in the request
     * @param schemaVersion       schemaVersion sent in the request
     * @param subTypeName         Subtype sent in the request
     * @param solutionId          solutionId from the application running on this kernel
     * @param contextLogger       Instance to log messages
     * @param redisClient         Redis Client to query subtype mappings from SMDM Customization Table
     * @param indexType           The index type for which this ES request is being processed.
     * @param esRestCl            ES client to later push the mapping to opensearch.
     * @param dnpContextRx        dnpContextRx
     * @param clientSchemaManager clientSchemaManager
     * @return Single that emits a set of stored fields for the given schemaId and appName
     * @throws Exception exception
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
                                                                                   DnpContextRx dnpContextRx,
                                                                                   ClientSchemaManager
                                                                                   clientSchemaManager)
                                                                                   throws Exception {
        return INSTANCE.getBaseOrSubTypeCacheEntryAndPushMappingToOS(appName, baseSchemaId, schemaVersion,
                subTypeName, solutionId, contextLogger, redisClient, indexType, esRestCl, dnpContextRx,
                clientSchemaManager);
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
     * @param clientSchemaManager  clientSchemaManager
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
                                                                                   DnpContextRx dnpContextRx,
                                                                                   ClientSchemaManager
                                                                                   clientSchemaManager) {
        return INSTANCE.getCacheEntryAndPushMappingToOS(appName, baseSchemaId, schemaVersion,
                subTypeName, solutionId, contextLogger, redisClient, indexType, esRestCl, dnpContextRx,
                clientSchemaManager);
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
     * @param clientSchemaManager  clientSchemaManager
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
                                                                                       DnpContextRx dnpContextRx,
                                                                                       ClientSchemaManager
                                                                                       clientSchemaManager) {
        boolean enableStripOffNonIndexedFields = FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS,
                false,
                dnpContextRx) && FeatureToggleClient.check(TL_23634_STRIP_OFF_NON_INDEXED_FIELDS + "_" + appName,
                true, dnpContextRx);
        contextLogger.debug("TL-64582 push mapping on request enableStripOffNonIndexedFields: {}",
                enableStripOffNonIndexedFields);
        if (isABaseTypeRequest(subTypeName)) {
            return getBaseTypeCacheEntry(appName, baseSchemaId,
                    schemaVersion, indexType, contextLogger, enableStripOffNonIndexedFields, clientSchemaManager);
        } else {
            return getSubTypeCacheEntryPushMappingToOSOnDelta(appName, baseSchemaId,
                    subTypeName, solutionId, contextLogger,
                    rcl, indexType, esClient, enableStripOffNonIndexedFields, clientSchemaManager, schemaVersion);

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
     * @param clientSchemaManager clientSchemamanager
     * @return Returns cached base and subtype mappings
     * @throws Exception exception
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
                                                                                              DnpContextRx ctx,
                                                                                              ClientSchemaManager
                                                                                              clientSchemaManager) {
        return getBaseOrSubTypeCacheEntryAndPushMappingToOS(appName, baseSchemaId,
                schemaVersion, subTypeName, solutionId, cl, rcl, indexType, es, ctx, clientSchemaManager)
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

    private void pushMappingForBaseOrSubtypeIfDelta(ElasticSearchCacheEntry redisCacheEntry,
                                                    ElasticSearchCacheEntry localCacheEntry,
                                                    ContextLogger contextLogger,
                                                    String baseSchemaId,
                                                    String subTypeName,
                                                    String subTypeCacheKey,
                                                    ESIndexTypeEnum indexType,
                                                    RestHighLevelClient esClient) {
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
                    throw new InternalException("Error while parsing the ES Mapping", e);
                }
            }
        } else {
            contextLogger.debug("OS_SUBTYPE: No Delta Detected for subTypeName: {}",
                    subTypeName);
        }
    }

    private Maybe<ElasticSearchCacheEntry> getSubTypeCacheEntryPushMappingToOSOnDelta(String appName,
                                                                                      String baseSchemaId,
                                                                                      String subTypeName,
                                                                                      String solutionId,
                                                                                      ContextLogger contextLogger,
                                                                                      Single<TLRedisClient> rcl,
                                                                                      ESIndexTypeEnum indexType,
                                                                                      RestHighLevelClient esClient,
                                                                                      Boolean isStrpOffNonIndxdFlds,
                                                                                      ClientSchemaManager
                                                                                      clientSchemaManager,
                                                                                      Integer schemaVersion) {
        if (StringUtils.isEmpty(solutionId)) {
            return Maybe.error(new BadRequestException("SolutionId is required to process subType requests"));
        }
        //1. Create the cache key to be used to query local cache
        String subTypeCacheKey = getSubTypeCacheKey(indexType, baseSchemaId, subTypeName);

        contextLogger.debug("Fetching schema and mapping from redis for schemaId: {} and subtype: {}"
                + baseSchemaId, subTypeName);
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
                    var vdbSchema = actionBatchGetSchemaDetailsSubTypesTypeDef.getVdbSchema();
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

                        if (indexType.equals(ESIndexTypeEnum.VECTOR)) {
                            SchemaRegistryInfo vdbSchemaRegistryInfo = SchemaRegistryInfo
                                    .parse(vdbSchema)
                                    .get();
                            vdbSchemaRegistryInfo.setSchemaVersion(schemaVersion);
                            contextLogger.debug("Loading schema into schemaManager for schemaId: {},"
                                    + vdbSchemaRegistryInfo.getSchemaInfoMapKey());
                            clientSchemaManager.loadSchema(List.of(vdbSchemaRegistryInfo));
                        }
                    } catch (Exception e) {
                        //We don't want customer requests to be incorrectly interpreted(indexed/stripped off)
                        //if we experience an exception here. Better to fail the request.
                        contextLogger.error("OS_SUBTYPE: Error occurred when reading"
                                + " providerName for subtype {} from redis", subTypeName);
                        throw e;
                    }

                    String esMappingFromRedis;
                    if (indexType.equals(ESIndexTypeEnum.VECTOR)) {
                        esMappingFromRedis = actionBatchGetSchemaDetailsSubTypesTypeDef.getVdbMapping();
                    } else {
                        esMappingFromRedis = actionBatchGetSchemaDetailsSubTypesTypeDef.getMapping();
                    }

                    contextLogger.debug("OS_SUBTYPE: ES Mapping fetched from Redis is: {}", esMappingFromRedis);

                    ElasticSearchCacheEntry localCacheEntry =
                            Optional.ofNullable(esMappingAndMappingFieldsMap
                            .getIfPresent(subTypeCacheKey)).orElse(new ElasticSearchCacheEntry());
                    String esMappingFromRedisWithoutTopLevel = SchemasRepo.removeTopLevelFields(esMappingFromRedis);
                    String esMappingFromRedisWithBaseTypeAsRoot =
                            getEsSubtypeMappingWithBaseTypeAtRoot(esMappingFromRedisWithoutTopLevel,
                                    baseSchemaId, appName, subTypeName);
                    ElasticSearchCacheEntry redisCacheEntry =
                            this.parseESMapping(esMappingFromRedisWithBaseTypeAsRoot,
                                    contextLogger, isStrpOffNonIndxdFlds);
                    redisCacheEntry.setEsSchema(vdbSchema);

                    contextLogger.debug("OS_SUBTYPE: Redis Cache Entry ES Mapping after parsing"
                            + ": {}", redisCacheEntry.getEsMapping());

                    pushMappingForBaseOrSubtypeIfDelta(redisCacheEntry,
                            localCacheEntry,
                            contextLogger,
                            baseSchemaId,
                            subTypeName,
                            subTypeCacheKey,
                            indexType,
                            esClient);

                    return finallyReturnSubtypeCacheEntry(subTypeCacheKey, contextLogger, redisCacheEntry);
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

    private Maybe<ElasticSearchCacheEntry> getBaseVectorSchemaMappingFromRedis(String baseSchemaId,
                                                                               ContextLogger contextLogger,
                                                                               ClientSchemaManager clientSchemaManager,
                                                                               String baseTypeCacheKey,
                                                                               Boolean enableStripOffNonIndexedFields,
                                                                               Integer schemaVersion) {


        return SchemaUtils
                .getBaseSchemaFromRedis(baseSchemaId, contextLogger)
                .flatMapMaybe(baseSchemaDetailsTypeDef -> {
                    contextLogger.debug("Loading base schema from redis into clientSchemaManager for schemaId: {}",
                            baseSchemaId);
                    var vdbMapping = baseSchemaDetailsTypeDef.getVdbMapping();
                    var vdbSchema = baseSchemaDetailsTypeDef.getVdbSchema();
                    //Default schemaVersion needs to be set when loading into clientSchemaManager
                    SchemaRegistryInfo vdbSchemaRegistryInfo = SchemaRegistryInfo.parse(vdbSchema)
                            .get();

                    vdbSchemaRegistryInfo.setSchemaVersion(
                            schemaVersion != null ? schemaVersion :
                                    vdbSchemaRegistryInfo.getSchemaVersion() != null
                                            ? vdbSchemaRegistryInfo.getSchemaVersion() : 0
                    );

                    clientSchemaManager.loadSchema(List.of(vdbSchemaRegistryInfo));

                    ElasticSearchCacheEntry redisEntry = this.parseESMapping(vdbMapping, contextLogger,
                            enableStripOffNonIndexedFields);
                    redisEntry.setEsSchema(vdbSchema);

                    esMappingAndMappingFieldsMap.put(baseTypeCacheKey, redisEntry);
                    return Maybe.just(Optional.ofNullable(esMappingAndMappingFieldsMap
                            .getIfPresent(baseTypeCacheKey)).orElse(new ElasticSearchCacheEntry()));
                });

    }

    private Maybe<ElasticSearchCacheEntry> getBaseTypeCacheEntry(String appName,
                                                                 String baseSchemaId,
                                                                 ESIndexTypeEnum indexType,
                                                                 ContextLogger contextLogger,
                                                                 Boolean enableStripOffNonIndexedFields) {

        String baseTypeCacheKey = getBaseTypeCacheKeyWithoutVersion(indexType, baseSchemaId);
        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {} where cache keyset is: {} ",
                baseTypeCacheKey, this.esMappingAndMappingFieldsMap.asMap().keySet());

        if (!esMappingAndMappingFieldsMap.asMap().isEmpty()
                && esMappingAndMappingFieldsMap.getIfPresent(baseTypeCacheKey) != null) {
            contextLogger.debug("getBaseTypeCacheEntry: Data found in cache for baseSchema: {}",baseTypeCacheKey);
            return Maybe.just(Optional.ofNullable(esMappingAndMappingFieldsMap.getIfPresent(baseTypeCacheKey))
                    .orElse(new ElasticSearchCacheEntry()));
        }

        return populateCacheFromSchemaRepo(appName, indexType, contextLogger, enableStripOffNonIndexedFields)
                .andThen(Maybe.fromCallable(() -> {
                    contextLogger.debug("OS_SUBTYPE: Finally querying local cache now "
                                    + "with key: {} when cache keyset is: {}",
                            baseTypeCacheKey, this.esMappingAndMappingFieldsMap.asMap().keySet());
                    return Optional.ofNullable(esMappingAndMappingFieldsMap.getIfPresent(baseTypeCacheKey))
                            .orElse(new ElasticSearchCacheEntry());
                }));
    }


    private Maybe<ElasticSearchCacheEntry> getBaseTypeCacheEntry(String appName,
                                                                 String baseSchemaId,
                                                                 Integer schemaVersion,
                                                                 ESIndexTypeEnum indexType,
                                                                 ContextLogger contextLogger,
                                                                 Boolean enableStripOffNonIndexedFields,
                                                                 ClientSchemaManager clientSchemaManager) {

        Map<String, ElasticSearchCacheEntry> baseTypeMapping;
        String baseTypeCacheKey;
        if (schemaVersion == null || indexType.equals(ESIndexTypeEnum.VECTOR)) {
            baseTypeCacheKey = getBaseTypeCacheKeyWithoutVersion(indexType, baseSchemaId);
            baseTypeMapping = esMappingAndMappingFieldsMap.asMap();
        } else {
            baseTypeCacheKey = getBaseTypeCacheKey(indexType, baseSchemaId, schemaVersion);
            baseTypeMapping = esBaseMappingMap;
        }

        contextLogger.debug("OS_SUBTYPE: Querying local cache for key: {} where cache keyset is: {} ",
                baseTypeCacheKey, baseTypeMapping.keySet());

        if (!baseTypeMapping.isEmpty()
                && baseTypeMapping.containsKey(baseTypeCacheKey)) {
            contextLogger.debug("getBaseTypeCacheEntry: Data found in cache for baseSchema: {}",baseTypeCacheKey);
            return Maybe.just(baseTypeMapping.getOrDefault(baseTypeCacheKey,
                    new ElasticSearchCacheEntry()));
        }

        if (indexType.equals(ESIndexTypeEnum.VECTOR)) {
            contextLogger.debug("getBaseTypeCacheEntry: fetching vdb schema and mapping from redis for schemaId: "
                    + "{}", baseSchemaId);
            return getBaseVectorSchemaMappingFromRedis(baseSchemaId,
                    contextLogger,
                    clientSchemaManager,
                    baseTypeCacheKey,
                    enableStripOffNonIndexedFields,
                    schemaVersion);
        }

        //3. Now that it doesn't exist in local cache, fall back and
        // fetch & load schema from schema repo into local cache.
        contextLogger.debug("OS_SUBTYPE: Key {} not found in local cache, "
                + "preparing to load elasticsearchmappingcache by querying schema cache", baseSchemaId);
        return populateCacheFromSchemaRepo(appName, indexType, contextLogger, enableStripOffNonIndexedFields)
                .andThen(Maybe.fromCallable(() -> {
                    contextLogger.debug("OS_SUBTYPE: Finally querying local cache now "
                                    + "with key: {} when cache keyset is: {}",
                            baseTypeCacheKey, baseTypeMapping.keySet());
                    return baseTypeMapping.getOrDefault(baseTypeCacheKey, new ElasticSearchCacheEntry());
                }));
    }

    private Completable populateCacheFromSchemaRepo(String appName,
                                                    ESIndexTypeEnum indexType,
                                                    ContextLogger contextLogger,
                                                    Boolean enableStripOffNonIndexedFields) {

        final ConcurrentMap<String, AtomicInteger> maxVersionsBySchemaId = new ConcurrentHashMap<>();
        return Observable.fromIterable(SchemasRepo.getInstance(null, contextLogger)
                        .getESMappingsWithSchemaInfo(appName))
                .map(esMappingEntry -> {
                    String cacheKeyForTheEntry
                            = getBaseTypeCacheKey(indexType,
                            esMappingEntry.getLeft(),
                            esMappingEntry.getMiddle());
                    return Triple.of(cacheKeyForTheEntry,
                            this.parseESMapping(esMappingEntry.getRight(),
                                    contextLogger, enableStripOffNonIndexedFields),
                            esMappingEntry.getMiddle());
                })
                .filter(triple -> StringUtils.isNotBlank(triple.getLeft())
                        && !(esMappingAndMappingFieldsMap.getIfPresent(triple.getLeft()) != null))
                .doOnNext(triple -> {
                    ElasticSearchCacheEntry baseEntry = triple.getMiddle();
                    contextLogger.debug("OS_SUBTYPE: Adding base type {} to ElasticSearchMappingCache"
                                    + " with stored field set: {} and mapping: {}",
                            triple.getLeft(), baseEntry.getMappingFieldsSet(), baseEntry.getEsMapping());
                    String cacheKey = triple.getLeft();
                    int firstColonIndex = cacheKey.indexOf(':');
                    int lastColonIndex = cacheKey.lastIndexOf(':');
                    String schemaId = cacheKey.substring(firstColonIndex + 1, lastColonIndex);

                    Integer schemaVersion = triple.getRight();
                    AtomicInteger maxVersionForSchemaId = maxVersionsBySchemaId.computeIfAbsent(
                            schemaId, k -> new AtomicInteger(0));

                    if (schemaVersion > maxVersionForSchemaId.get()) {
                        esMappingAndMappingFieldsMap.put(cacheKey.substring(0, triple.getLeft().lastIndexOf(':')),
                                baseEntry);
                        maxVersionForSchemaId.set(schemaVersion);
                    }

                    esBaseMappingMap.put(cacheKey, baseEntry);
                })
                .ignoreElements();
    }


    private String getBaseTypeCacheKey(ESIndexTypeEnum indexType,
                                       String baseSchemaId,
                                       Integer schemaVersion) {
        return indexType.toString() + ":" + baseSchemaId + ":v" + schemaVersion;
    }

    private String getBaseTypeCacheKeyWithoutVersion(ESIndexTypeEnum indexType,
                                                     String baseSchemaId) {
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
                                                                          ContextLogger contextLogger,
                                                                          ElasticSearchCacheEntry redisCacheEntry) {
        contextLogger.debug("OS_SUBTYPE: Finally querying local cache for subTypeKey: {} from cache, which currently"
                + " contains keyset: {}", subTypeKey, this.esMappingAndMappingFieldsMap.asMap().keySet());
        if (this.esMappingAndMappingFieldsMap.getIfPresent(subTypeKey) != null) {
            ElasticSearchCacheEntry foundEntry = this.esMappingAndMappingFieldsMap.getIfPresent(subTypeKey);
            contextLogger.debug("OS_SUBTYPE: Entry found in cache for subTypeKey: {} "
                            + "with mappingFieldSet: {} and mapping: {}",
                    subTypeKey, foundEntry.getMappingFieldsSet(), foundEntry.getEsMapping());
            return Maybe.just(foundEntry);
        }
        contextLogger.debug("OS_SUBTYPE: Entry not found in cache for key: {} returning the redis entry. ",
                subTypeKey);
        return Maybe.just(redisCacheEntry);
    }


    /***
     * Checks if there is any difference between the mapping stored in redis vs the mapping in local cache.
     * @param esMappingFromRedis The mapping we fetched from redis.
     * @param esMappingFromLocalCache The mapping we fetched from local cache.
     * @return True if there is delta, False if there is no delta.
     */
    private static boolean isDeltaDetected(String esMappingFromRedis, String esMappingFromLocalCache) {
//        return !esMappingFromRedis.equals(esMappingFromLocalCache);
        return true;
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
                INSTANCE.esMappingAndMappingFieldsMap.asMap().keySet());

        INSTANCE.esMappingAndMappingFieldsMap.invalidate(cacheKey);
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
                                                   Boolean enableStripOffNonIndexedFields) {
        Triple<String, String, Pair<Set<Pair<String, Boolean>>, Map<String, String>>> parsedESMapping =
                ElasticsearchUtils.parseESMapping(esMapping, contextLogger, enableStripOffNonIndexedFields);
        contextLogger.debug("Schema Name: {}, Modified ES Mapping: {}, Field Mapping: {}", parsedESMapping.getLeft(),
                parsedESMapping.getMiddle(), parsedESMapping.getRight());

        return new ElasticSearchCacheEntry(parsedESMapping.getMiddle(),
                parsedESMapping.getRight().getLeft(),
                parsedESMapping.getRight().getRight());
    }
}


