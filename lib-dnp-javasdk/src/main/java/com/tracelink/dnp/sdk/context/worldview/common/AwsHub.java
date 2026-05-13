package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.factory.CoreClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.InternalElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.regions.Region;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.SchemasRepo.ES_MAPPINGS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.ES_SCHEMAS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.LH_SCHEMAS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.RELATIONSHIPS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.TYPES_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.VDB_MAPPINGS_KEY;
import static com.tracelink.dnp.sdk.context.SchemasRepo.VDB_SCHEMAS_KEY;

public class AwsHub implements SchemaRepoObserver {

    private static final Map<Integer, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private static final Map<SchemaType,
            ClientSchemaManager> SCHEMA_VALIDATOR_MAP = Maps.newConcurrentMap();
    private static final AtomicBoolean SKIP_BOOTSTRAP_ELASTICSEARCH_INDEX =  new AtomicBoolean(false);
    private final AwsClientConfiguration clientConfig;
    private final CoreClientsCache clientsCache;
    private final ContextLogger logger;
    private final Vertx vertx;
    private DnpContextRx dnpContextRx;

    private ModuleContext moduleContext;

    // supported client classes
    private static final List<Class<?>> SUPPORTED_CLASSES = Arrays.asList(
            org.opensearch.client.RestHighLevelClient.class
    );

    /**
     * AwsHub Constructor
     *
     * @param vertx         Vertx vertx
     * @param moduleContext Module context
     * @param contextLogger Shared Logger {@link ContextLogger}
     */
    private AwsHub(Vertx vertx, ModuleContext moduleContext, ContextLogger contextLogger) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        // (cache size: 50, time to live: 45 mins, need to be below the default expiry of AWS security token of 60 mins)
        this.clientsCache = new CoreClientsCache(50, 45, TimeUnit.MINUTES, SUPPORTED_CLASSES, contextLogger);
        this.logger = contextLogger;
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        contextLogger.debug("AwsHub instance has been created old");
    }

    /**
     * AwsHub Constructor
     *
     * @param vertx         Vertx vertx
     * @param moduleContext Module context
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param dnpContextRx Shared Logger {@link ContextLogger}
     */
    private AwsHub(Vertx vertx,
                   ModuleContext moduleContext,
                   ContextLogger contextLogger,
                   DnpContextRx dnpContextRx) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        // (cache size: 50, time to live: 45 mins, need to be below the default expiry of AWS security token of 60 mins)
        this.clientsCache = new CoreClientsCache(50, 45, TimeUnit.MINUTES, SUPPORTED_CLASSES, contextLogger);
        this.logger = contextLogger;
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.dnpContextRx = dnpContextRx;
        contextLogger.debug("AwsHub instance has been created new");
    }

    /**
     * Initialization method to pass self in as a SchemasRepo listener after construction.
     */
    private AwsHub initialize() {
        SchemasRepo schemasRepo = SchemasRepo.getInstance(vertx, logger);
        logger.debug("Adding AwsHub schema listener...");
        schemasRepo.addListener(this);
        logger.debug("Adding schemas to ClientSchemaManager...");
        refreshSchemas(schemasRepo, this.moduleContext.getApplicationName());
        return this;
    }

    /**
     * Static Factory for AwsHub.
     *
     * @param vertx         Vertx instance
     * @param moduleContext Module context
     * @param contextLogger context logger {@link ContextLogger}
     * @return AwsHub. This is just a control container to manage AWS clients.
     */
    public static AwsHub getInstance(Vertx vertx, ModuleContext moduleContext, ContextLogger contextLogger) {
        contextLogger.debug("AwsHub getInstance called old");
        return CONCURRENT_HUBMAP.computeIfAbsent(moduleContext.moduleHash(), context ->
                new AwsHub(vertx, moduleContext, contextLogger).initialize());
    }

    /**
     * Static Factory for AwsHub.
     *
     * @param vertx         Vertx instance
     * @param moduleContext Module context
     * @param contextLogger context logger {@link ContextLogger}
     * @param dnpContextRx dnpContextRx {@link DnpContextRx}
     * @return AwsHub. This is just a control container to manage AWS clients.
     */
    public static AwsHub getInstance(Vertx vertx,
                                     ModuleContext moduleContext,
                                     ContextLogger contextLogger,
                                     DnpContextRx dnpContextRx) {
        contextLogger.debug("AwsHub getInstance called new");
        return CONCURRENT_HUBMAP.computeIfAbsent(moduleContext.moduleHash(), context ->
                new AwsHub(vertx, moduleContext, contextLogger, dnpContextRx).initialize());
    }

    /**
     * Getter
     *
     * @param schemaType Schema type e.g. S3, Elasticsearch
     * @return ClientSchemaManager
     */
    public ClientSchemaManager getSchemaValidator(SchemaType schemaType) {
        return SCHEMA_VALIDATOR_MAP.computeIfAbsent(schemaType, validator -> new ClientSchemaManager(schemaType));
    }

    /**
     * Returns S3ClientRx if exists in the clients
     * Creates, stores and returns S3ClientRx w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param dataspace     dataspace
     * @param coreClientFactory Factory class that has details on how to build the client
     * @param clientClass   clientClass
     * @param <T>           generic type for client
     * @param contextLogger context logger {@link ContextLogger}
     * @param awsClientConfiguration AWS Client configuration object
     * @return Client client
     */
    public <T> T getClient(String dataspace,
                           CoreClientFactory coreClientFactory,
                           Class<T> clientClass,
                           ContextLogger contextLogger,
                           AwsClientConfiguration awsClientConfiguration) {
        // try to get from cache
        T clientFromCache = getClient(
                clientConfig.getRegion(),
                dataspace,
                clientClass,
                contextLogger);

        if (clientClass.isInstance(clientFromCache)) {
            contextLogger.debug("getRxClient getClient {} {} ", clientFromCache.getClass().getName(),
                    clientFromCache.hashCode());
            return clientFromCache;
        } else {
            // if not found in cache, or not an instance of S3Client create a new one and add it to cache
            synchronized (clientsCache) {
                // try to get from cache again
                // (in case of any other thread has already put the client to the cache during synchronization)
                T clientFromCache2 =
                        getClient(
                                clientConfig.getRegion(),
                                dataspace,
                                clientClass,
                                contextLogger);

                if (clientClass.isInstance(clientFromCache2)) {
                    contextLogger.debug("getRxClient getClient 2, {} {} ",
                            clientFromCache2.getClass().getName(),
                            clientFromCache2.hashCode());
                    return clientFromCache2;
                } else {
                    return createClient(dataspace, coreClientFactory, clientClass,
                            contextLogger, awsClientConfiguration);
                }
            }
        }
    }

    /**
     * Get client from cache
     *
     * @param region        AwsRegion
     * @param dataspace     dataspace
     * @param clientClass   clientClass
     * @param <T>           generic type for client
     * @param contextLogger context logger {@link ContextLogger}
     * @return Client instance
     */
    private <T> T getClient(Region region, String dataspace, Class<T> clientClass, ContextLogger contextLogger) {
        // construct cache key -> region::dataspace::clientClass
        String key = String.format("%s::%s::%s", region, dataspace, clientClass.getName());

        // try to find client in cache
        T clientFromCache = clientsCache.getClient(key, clientClass);
        if (clientFromCache != null) {
            if (clientClass.isInstance(clientFromCache)) {
                return clientClass.cast(clientFromCache);
            } else {
                // found an invalid client instance, log and evict the client
                contextLogger.error(String.format(
                        "Found invalid client instance in cache for key %s, expected instance of %s, but found %s",
                        key, clientClass, clientFromCache.getClass())
                );
                clientsCache.evictClientWithKey(key);
            }
        }
        return null;
    }

    /**
     * Returns new Rx ClientRx
     *
     * @param dataspace     dataspace
     * @param coreClientFactory Factory class that has details on how to build the client
     * @param clientClass   clientClass
     * @param <T>           generic type for client
     * @param contextLogger context logger {@link ContextLogger}
     * @param awsClientConfiguration AWS Client configuration object
     * @return Client client
     */
    public <T> T createClient(String dataspace,
                              CoreClientFactory coreClientFactory,
                              Class<T> clientClass,
                              ContextLogger contextLogger,
                              AwsClientConfiguration awsClientConfiguration) {

        contextLogger.debug("getRxClient getClient createCoreClient");
        T genericClient = coreClientFactory.createCoreClient(clientClass, vertx,
                awsClientConfiguration);
        clientsCache.putClient(clientConfig.getRegion(), dataspace,
                clientClass, genericClient);
        contextLogger.debug("getRxClient getClient {} genericClient : {}",
                genericClient.getClass().getName(),
                genericClient.hashCode());
        return genericClient;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    @Override
    public Completable update(SchemasRepo repo,
                              String appNameFrmSchemaRepo,
                              Map<String, String> newItems,
                              ModuleContext moduleCtxFrmSchemaRepo) {
        return Completable.fromAction(() -> {
            final String uuid = UUID.randomUUID().toString();
            logger.debug(() -> "TESTING UPDATE METHOD BEFORE uuid: " + uuid
                    + ", moduleCtxFrmSchemaRepo.getModuleName(): "
                    + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getModuleName() : "null")
                    + ", this.getModuleContext().getModuleName(): "
                    + this.getModuleContext().getModuleName()
                    + ", moduleCtxFrmSchemaRepo.getManifestId(): "
                    + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getManifestId() : "null")
                    + ", this.getModuleContext().getManifestId(): "
                    + this.getModuleContext().getManifestId()
                    + ", moduleCtxFrmSchemaRepo.getApplicationName(): "
                    + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getApplicationName() : "null")
                    + ", this.getModuleContext().getApplicationName(): "
                    + this.getModuleContext().getApplicationName()
                    + ", appNameFrmSchemaRepo: " + appNameFrmSchemaRepo
                    + ", moduleCtxFrmSchemaRepo.moduleHash: "
                    + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.moduleHash() : "null")
                    + ", this.getModuleContext().moduleHash: " + this.getModuleContext().moduleHash());
            if ((moduleCtxFrmSchemaRepo != null
                    && moduleCtxFrmSchemaRepo.moduleHash() == this.getModuleContext().moduleHash())
                    || (moduleCtxFrmSchemaRepo == null
                    && appNameFrmSchemaRepo.equals(this.getModuleContext().getApplicationName()))) {
                logger.debug(() -> "TESTING UPDATE METHOD AFTER uuid: " + uuid
                        + ", moduleCtxFrmSchemaRepo.getModuleName(): "
                        + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getModuleName() : "null")
                        + ", this.getModuleContext().getModuleName(): "
                        + this.getModuleContext().getModuleName()
                        + ", moduleCtxFrmSchemaRepo.getManifestId(): "
                        + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getManifestId() : "null")
                        + ", this.getModuleContext().getManifestId(): "
                        + this.getModuleContext().getManifestId()
                        + ", moduleCtxFrmSchemaRepo.getApplicationName(): "
                        + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.getApplicationName() : "null")
                        + ", this.getModuleContext().getApplicationName(): "
                        + this.getModuleContext().getApplicationName()
                        + ", appNameFrmSchemaRepo: " + appNameFrmSchemaRepo
                        + ", moduleCtxFrmSchemaRepo.moduleHash: "
                        + (moduleCtxFrmSchemaRepo != null ? moduleCtxFrmSchemaRepo.moduleHash() : "null")
                        + ", this.getModuleContext().moduleHash: "
                        + this.getModuleContext().moduleHash());
                logger.debug("uuid: {}, New schemas detected, refreshing ClientSchemaManager...", uuid);
                loadNewSchemas(newItems);
                var newEsMappings = newItems.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith(ES_MAPPINGS_KEY))
                        .map(Map.Entry::getValue)
                        .map(SchemasRepo::removeTopLevelFields)
                        .collect(Collectors.toList());

                var newVDBMappings = newItems.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith(VDB_MAPPINGS_KEY))
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toList());
                logger.debug("uuid:{}, New schemas detected, refreshing ClientSchemaManager..."
                        + "newEsMappings.size: {}", uuid, newEsMappings.size());
                logger.debug("uuid:{}, New schemas detected, refreshing ClientSchemaManager ESMapping..."
                        + "newEsMappings: {}", uuid, newEsMappings);

                logger.debug("uuid:{}, New schemas detected, refreshing ClientSchemaManager..."
                        + "newVDBMappings.size: {}", uuid, newVDBMappings.size());
                logger.debug("uuid:{}, New schemas detected, refreshing ClientSchemaManager ESMapping..."
                        + "newVDBMappings: {}", uuid, newVDBMappings);
                Pair<List<String>, List<String>> pair = ImmutablePair.of(newEsMappings, newVDBMappings);
                if (this.dnpContextRx != null) {
                    loadElasticsearchMappings(pair, this.dnpContextRx, uuid);
                } else {
                    logger.warn("uuid:{}, this.dnpContextRx found as null", uuid);
                }
            } else {
                logger.debug("uuid:{}, update ELSE executed", uuid);
            }
        });
    }

    @Override
    public Completable remove(SchemasRepo repo, String appName) {
        return Completable.complete();
    }

    /**
     * Loads mappings to Es
     * @param newPairOfVDBAndESMapping es mappings
     */
    private void loadElasticsearchMappings(Pair<List<String>, List<String>> newPairOfVDBAndESMapping,
                                           DnpContextRx dnpContextRx, String uuid)
            throws InternalServerErrorException, InterruptedException {

        if ((newPairOfVDBAndESMapping.getLeft() != null && !newPairOfVDBAndESMapping.getLeft().isEmpty())
                || (newPairOfVDBAndESMapping.getRight() != null && !newPairOfVDBAndESMapping.getRight().isEmpty())) {
            var client = new InternalElasticsearchClientFactory(logger, vertx,
                    ModuleContext
                            .builder()
                            .withModuleName(this.moduleContext.getModuleName())
                            .build())
                    .getClient();
            if (((DnpContextRxImpl) dnpContextRx).getRedisClient() != null) {
                logger.debug("uuid:{}, calling pushESMappingForModuleWithLock",
                        uuid);
                ElasticsearchUtils.pushESMappingForModuleWithLock(dnpContextRx, newPairOfVDBAndESMapping, client,
                        ((DnpContextRxImpl) dnpContextRx).getRedisClient(), logger);
            } else {
                logger.warn("uuid:{}, ((DnpContextRxImpl)dnpContextRx).getRedisClient() found as null",
                        uuid);
            }
        }
    }

    private void refreshSchemas(SchemasRepo schemasRepo, String appName) {
        for (var schemaType: SchemaType.values()) {
            ClientSchemaManager clientSchemaManager = getSchemaValidator(schemaType);

            // TODO: This is hardcoded for now, but we want to create a generic method to support more backend tech
            //  that takes two params: appName and schemaType
            //  Note that SchemaType.TLDB is pointing to SchemaType.S3. This needs to change when TLDB ports schema
            //  validation to consume the sdk ClientSchemaManager.
            List<String> schemas = Collections.EMPTY_LIST;
            if (schemaType == SchemaType.S3) {
                schemas = schemasRepo.getListOfTypesAndRelationshipsSchemasForAppNonRx(appName);
            } else if (schemaType == SchemaType.TLDB) {
                schemas = schemasRepo.getListOfTypesAndRelationshipsSchemasForAppNonRx(appName);
            } else if (schemaType == SchemaType.ELASTICSEARCH) {
                schemas = schemasRepo.getListOfESSchemasForAppNonRx(appName, ES_SCHEMAS_KEY);
            } else if (schemaType == SchemaType.VECTOR) {
                schemas = schemasRepo.getListOfESSchemasForAppNonRx(appName, VDB_SCHEMAS_KEY);
            } else if (schemaType == SchemaType.LAKEHOUSE) {
                schemas = schemasRepo.getListOfLakehouseSchemasForAppNonRx(appName, LH_SCHEMAS_KEY);
            } else if (schemaType == SchemaType.WEC) {
                schemas = schemasRepo.getListOfTypesAndRelationshipsSchemasForAppNonRx(appName);
            }
            refreshSchemasHelper(clientSchemaManager, schemas);
        }

    }

    /**
     * Load new items inside ClientSchemaManager
     * @param newItems items to be loaded inside ClientSchemaManager
     */
    private void loadNewSchemas(Map<String,String> newItems) {
        for (var schemaType: SchemaType.values()) {
            ClientSchemaManager clientSchemaManager = getSchemaValidator(schemaType);
            logger.debug("loadNewSchemas newItems:{}", newItems);

            var schemas = newItems.entrySet().stream()
                    .filter(entry -> {
                        logger.debug("loadNewSchemas entry.getKey():{}", entry.getKey());
                        if (schemaType.equals(SchemaType.S3) || schemaType.equals(SchemaType.TLDB)
                                || schemaType.equals(SchemaType.WEC)) {
                            return entry.getKey().startsWith(TYPES_KEY)
                                    || entry.getKey().startsWith(RELATIONSHIPS_KEY);
                        } else if (schemaType.equals(SchemaType.VECTOR)) {
                            return entry.getKey().startsWith(VDB_SCHEMAS_KEY);
                        } else if (schemaType.equals(SchemaType.LAKEHOUSE)) {
                            return entry.getKey().startsWith(LH_SCHEMAS_KEY);
                        }
                        return entry.getKey().startsWith(ES_SCHEMAS_KEY);
                    })
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toList());

            refreshSchemasHelper(clientSchemaManager, schemas);
        }
    }

    /**
     * Helper function to load schemas inside clientSchemaManager
     * @param clientSchemaManager clientSchemaManager
     * @param schemas schemas to be loaded
     */
    private void refreshSchemasHelper(ClientSchemaManager clientSchemaManager, List<String> schemas) {

        if (CollectionUtils.isEmpty(schemas)) {
            logger.warn("No app schemas found to validate. Skipping registry.");
        } else {
            clientSchemaManager.toRegistryInfoList(schemas)
                    .flatMap((schemasInfo -> Try.run(() -> clientSchemaManager.loadSchema(schemasInfo))))
                    .onSuccess(() -> {
                        var formattedSchemas = clientSchemaManager.getAllSchemas().stream()
                                .map(schema -> String.format("id: %s, version: %s",
                                        schema.getSchemaId(), schema.getSchemaVersion()))
                                .collect(Collectors.toList());
                        logger.info("Loaded schemas into ClientSchemaManager: Size {}, Schemas: {}, SchemaType:"
                                + " {}", schemas.size(), formattedSchemas, clientSchemaManager.schemaType);
                    })
                    .onFailure(throwable -> logger.error("Failed to initialize ClientSchemaManager", throwable))
                    .get();
            //Calling the get at the end to propagate the failure of the Try if the above logic fails.
            //Normally is should be chained with other Trys.
        }
    }

    public static boolean getSkipBootstrapElasticsearchIndex() {
        return SKIP_BOOTSTRAP_ELASTICSEARCH_INDEX.get();
    }

    public static void setSkipBootstrapElasticsearchIndex(boolean value) {
        AwsHub.SKIP_BOOTSTRAP_ELASTICSEARCH_INDEX.set(value);
    }
}
