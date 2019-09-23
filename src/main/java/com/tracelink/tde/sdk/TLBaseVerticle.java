package com.tracelink.tde.sdk;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.awsclient.models.AwsConfig;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.events.client.TLEventClient;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.tde.sdk.utils.PropertiesUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.Future;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;

import static org.apache.commons.lang3.StringUtils.isNotEmpty;


public abstract class TLBaseVerticle extends AbstractVerticle {

    protected final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();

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
    public void start(io.vertx.core.Future<Void> startFuture) throws Exception {

        isLocal = propertiesUtils.isLocal();

        disableRouting = propertiesUtils.disableRouting();

        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();
        // Create PrefixLookupManager and AWS client
        // To disable routing if people set both isLocal and disableRouting as true
        if (isLocal && disableRouting) {
            postBuildLookupMgrStage(startFuture);
        } else {
            registerPrefixLookupManager()
                    .subscribe(
                            (lookupManager) -> {
                                logger.info("Created Prefix Lookup Manager.");
                                postBuildLookupMgrStage(startFuture);
                            },
                            error -> {
                                String errMsg = "Fail to create Prefix Lookup Manager.";
                                logger.error(errMsg, error);
                                startFuture.fail(errMsg);
                            });
        }

        vertx.exceptionHandler(event -> {
            // do what you meant to do on uncaught exception, e.g.:
            logger.error("Hugely Bad! {} throws exception: {}", event, event.getStackTrace());
        });
    }

    private void postBuildLookupMgrStage(io.vertx.core.Future<Void> startFuture) {
        registerAwsClient();

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
        vertx.executeBlocking(this::registerConsumers, false, (rslt) -> {
            if (rslt.succeeded()) {
                onStartup();
            }
            startFuture.complete();
        });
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

    protected abstract void onStartup();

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

    public abstract void registerConsumers(Future<Object> future);

}
