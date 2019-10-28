package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.sdk.awsclient.TLAwsClient;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;

import java.nio.charset.Charset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;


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
    private ModuleContext moduleContext;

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

    /**
     * Entry point for Verticle
     *
     * @return Completable
     */
    @Override
    public Completable rxStart() {
        return startupRoutine()
                .doOnComplete(() -> logger.info("Completed start up routine"))
                .doOnError(ex -> logger.error("Failed to start module !"))
                // if there is an error starting the app, call rxStop
                .onErrorResumeNext(ex -> rxStop())
                .onErrorComplete();
    }

    /**
     * Helper function to start the module
     *
     * @return Completable
     */
    private Completable startupRoutine() {

        // Create PrefixLookupManager and AWS client
        // To disable routing if people set both isLocal and disableRouting as true
        isLocal = propertiesUtils.isLocal();
        disableRouting = propertiesUtils.disableRouting();
        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();

        var threadPoolSize = Integer.valueOf(config.getString("threadPoolSize", "20"));
        threadPool = Executors.newFixedThreadPool(threadPoolSize);

        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .doOnSuccess(ign -> logger.info("Created Prefix Lookup Manager."))
                    .doOnError(error -> {
                        String errMsg = "Fail to create Prefix Lookup Manager.";
                        logger.error(errMsg, error);
                    })
                    .flatMapCompletable(lookupManager -> postBuildLookupMgrStage());
        }
    }

    private Completable postBuildLookupMgrStage() {
        return registerAwsClient()
                // NOTE: the use of defer here since we want to chain completables
                // but wait for the previous one to complete
                .andThen(Completable.defer(this::loadLocalConfig))
                .andThen(Completable.defer(() -> RxUtils.rxBlocking(this::registerConsumers, threadPool)
                        .doOnComplete(() -> logger.info("Completed registering of consumers"))))
                // defer is used on purpose here
                // we want to wait for the registering of handlers to be complete before we start the app
                .andThen(Completable.defer(this::onStartup));

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
    }

    private Completable loadLocalConfig() {
        if (isLocal) {
            return Single.fromCallable(() -> ResourceUtils.loadResource(LOCAL_CONFIG_NAME))
                    .filter(cfg -> !Strings.isNullOrEmpty(cfg))
                    .flatMapCompletable(this::parseLocalConfig)
                    .doOnError(error -> logger.info("no local config found, just skip."))
                    .onErrorComplete();
        }

        return Completable.complete();

    }

    private Completable parseLocalConfig(String cfgStr) {
        return Maybe.just(Optional.ofNullable(cfgStr))
                .flatMap(cfgStrOptional -> {
                    if (cfgStrOptional.isEmpty()) {
                        return Maybe.error(new NullPointerException("Got empty config"));
                    } else {
                        return Maybe.just(Json.decodeValue(cfgStrOptional.get(), Map.class).get());
                    }
                })
                .map(com.tracelink.dnp.utils.parser.JsonObject::new)
                .flatMapCompletable(configJson -> Observable.fromIterable(configJson.getMap().entrySet())
                        .doOnNext(entry -> config.put(entry.getKey(), entry.getValue()))
                        .ignoreElements()
                        .doOnComplete(() -> logger.info("Successfully got local config: " + config.encodePrettily())))
                .doOnError(ex -> logger.error("Local config is not valid", ex));
    }

    @Override
    public Completable rxStop() {
        // NOTE: the use of defer here since we want to chain completables
        // but wait for the previous one to complete
        return onStop()
                // shutdown the thread pool executor
                .andThen(Completable.fromAction(() -> threadPool.shutdownNow()))
                // unregister the consumers
                .andThen(Completable.defer(this::rxUnRegisterConsumers)
                        .doOnComplete(() -> logger.info("Stopped app")))
                // close vertx
                .andThen(Completable.defer(() -> vertx.rxClose()
                        .doOnComplete(() -> logger.info("Closed vertx"))))
                // we need to close the vertx even if there is an error raised
                .doOnError(ex -> vertx.close())
                .onErrorComplete();
    }

    private String getDefaultAwsConfig() {
        var is = TLApplicationVerticle.class.getResourceAsStream("/default-s3-config.json");
        return Try.of(() -> IOUtils.toString(is, Charset.defaultCharset()))
                .orElse("");
    }

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to start the app
     *
     * @return Completable
     */
    protected abstract Completable onStartup();

    protected Completable registerAwsClient() {

        return Single.fromCallable(() -> getModuleContext().orElseThrow(ex ->
                new NullPointerException("Failed to create module context")))
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                // return default config if there is an error
                .onErrorReturnItem(getDefaultAwsConfig())
                .switchIfEmpty(Maybe.just(getDefaultAwsConfig()))
                .doOnSuccess(config -> logger.info("Got AWS config: " + config))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfig.class)
                        .map(Maybe::just)
                        .getOrElseGet(Maybe::error))
                .flatMap(awsConfig -> Maybe.fromCallable(() -> TLAwsClient.builder()
                        .withAwsConfig(awsConfig)
                        .build()))
                .doOnSuccess(TLAwsRegistry::setAwsClient)
                .doOnSuccess(ign -> logger.info("Created TLAwsClient"))
                .doOnError(e -> logger.error("Failed to create aws client", e))
                .ignoreElement();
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

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to shutdown the app
     *
     * @return Completable
     */
    protected abstract Completable onStop();

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to unregister services
     *
     * @return Completable
     */
    public abstract Completable rxUnRegisterConsumers();

    public abstract void registerConsumers();

}
