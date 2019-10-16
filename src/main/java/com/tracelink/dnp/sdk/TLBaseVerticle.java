package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.sdk.awsclient.TLAwsClient;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.RxUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


public abstract class TLBaseVerticle extends AbstractVerticle {

    protected final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);

    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected ExecutorService threadPool;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return String.format("%s:%s", namespace, getVerticleName());
    }

    protected Try<ModuleContext> getModuleContext() {

        return Try.of(() -> ModuleContext.builder()
                .withDeploymentName(config.getString("deploymentName"))
                .withProvider(config.getString("provider"))
                .withModuleName(config.getString("moduleName"))
                .withBuildName(config.getString("buildName"))
                .withAppName(config.getString("appName"))
                .withJar(config.getString("jar"))
                .withDeployedAt(config.getString("deployedAt"))
                .withAws(config.getString("aws"))
                .build()
        );
    }

    @Override
    public Completable rxStart() {

        isLocal = propertiesUtils.isLocal();

        disableRouting = propertiesUtils.disableRouting();

        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();

        var threadPoolSize = Integer.valueOf(config.getString("threadPoolSize", "20"));
        threadPool = Executors.newFixedThreadPool(threadPoolSize);

        // Create PrefixLookupManager and AWS client
        // To disable routing if people set both isLocal and disableRouting as true
        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .doOnError(error -> {
                        String errMsg = "Fail to create Prefix Lookup Manager.";
                        logger.error(errMsg, error);
                    })
                    .flatMap(lookupManager ->  {
                        logger.info("Created Prefix Lookup Manager.");
                        return postBuildLookupMgrStage().toSingle(() -> lookupManager);
                    })
                    .ignoreElement();
        }
    }

    private Completable postBuildLookupMgrStage() {
        registerAwsClient();

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
        loadLocalConfig();
        return RxUtils.rxBlocking(this::registerConsumers, threadPool)
                .doOnSuccess(x -> onStartup())
                .ignoreElement();
    }

    private Completable loadLocalConfig() {
        if (isLocal) {
            return Try.of(() -> ResourceUtils.loadResource(LOCAL_CONFIG_NAME))
                    .filter(cfg -> !Strings.isNullOrEmpty(cfg))
                    .onFailure(error -> logger.info("no local config found, just skip."))
                    .map(this::parseLocalConfig)
                    .getOrElseGet(Completable::error);
        }

        return Completable.complete();

    }

    private Completable parseLocalConfig(String cfgStr) {
        return Try.ofNullable(cfgStr)
                .map(configStr -> Json.decodeValue(configStr, Map.class))
                .flatMap(cfgTry -> cfgTry.map(cfg -> new com.tracelink.dnp.utils.parser.JsonObject(cfg)))
                .map(configJson -> {
                    configJson.getMap()
                            .forEach((name, value) -> config.put(name, value));
                    logger.info("Successfully get local config: " + config);
                    return Completable.complete();
                })
                .onFailure(e -> logger.error("Local config is not valid", e))
                .getOrElseGet(Completable::error);
    }

    @Override
    public void stop(io.vertx.core.Future<Void> future) throws Exception {
        Maybe.merge(onStop(), rxUnRegisterConsumers())
                .doOnEach(x -> future.complete());
//        finializeTracing();
    }

    private String getDefaultAwsConfig() {
        var is = TLApplicationVerticle.class.getResourceAsStream("/default-s3-config.json");
        return Try.of(() -> IOUtils.toString(is, Charset.defaultCharset()))
                .orElse("");
    }

    protected abstract Completable onStartup();

    protected void registerAwsClient() {
        var json = getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .orElse(getDefaultAwsConfig());

        Yaml.decodeValue(json, AwsConfig.class)
                .mapTry(awsConfig -> TLAwsClient.builder()
                        .withAwsConfig(awsConfig)
                        .build())
                .onSuccess(awsClient -> {
                    TLAwsRegistry.setAwsClient(awsClient);
                    logger.info("Created TLAwsClient");
                })
                .onFailure(e -> logger.error("Failed to create aws client", e));
    }

    protected Single<PrefixLookupManager> registerPrefixLookupManager() {

        if (PrefixLookupRegistry.getPrefixLookupManager() != null) {
            return Single.just(PrefixLookupRegistry.getPrefixLookupManager());
        }

        String redisAddr = System.getenv("REDIS_ADDR") != null
                ? System.getenv("REDIS_ADDR") : "localhost";

        String redisPort = System.getenv("REDIS_PORT") != null
                ? System.getenv("REDIS_PORT") : "6379";

        logger.info(String.format("Redis Server address: %s, port: %s", redisAddr, redisPort));

        Single<PrefixLookupManager> lookupManager =
                new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
                        redisAddr,
                        Integer.valueOf(redisPort),
                        vertx).build()
                        .init()
                        .map(prefixLookupManager -> {
                            PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);
                            return prefixLookupManager;
                        });

        return lookupManager;
    }

    protected abstract Maybe<Object> onStop() throws Exception;

    public abstract Maybe<Object> rxUnRegisterConsumers();

    public abstract Completable registerConsumers();

}
