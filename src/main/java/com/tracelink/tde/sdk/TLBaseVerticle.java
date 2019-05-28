package com.tracelink.tde.sdk;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.awsclient.models.AwsConfig;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.exceptions.InternalException;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.tde.sdk.utils.PropertiesUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.ext.web.RoutingContext;
import org.apache.commons.io.IOUtils;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.util.Optional;
import java.util.Properties;
//import io.vertx.servicediscovery.Record;

public abstract class TLBaseVerticle extends AbstractVerticle {

    protected final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
//    protected TLConfigRetriever tlConfigRetriever;
//    protected JaegerTracer tracer;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return String.format("%s:%s", namespace, getVerticleName());
    }



    @Override
    public void start(io.vertx.core.Future<Void> startFuture) throws Exception {

        isLocal = propertiesUtils.isLocal();

        disableRouting = propertiesUtils.disableRouting();
//        initializeTracing();
//
//        tlEventClient = new TLEventClient(vertx, tracer);
//        tlConfigRetriever = new TLConfigRetriever(vertx);
//        tlConfigRetriever.initialize();
//        tlConfigRetriever.rxGetConfig()
//                .doOnSuccess(x -> logger.info(x.encodePrettily()))
//                .subscribe();
        Context context = vertx.getOrCreateContext();
        config = context.config();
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
        try {
            var json = Optional.ofNullable(config)
                    .map(x -> x.getString("aws"))
                    .orElse(getDefaultAwsConfig());

            var awsConfig = Json.decodeValue(json, AwsConfig.class);
            TLAwsClient awsClient = TLAwsClient.builder()
                    .withAwsConfig(awsConfig)
                    .build();
            TLAwsRegistry.setAwsClient(awsClient);
            logger.info("Created TLAwsClient");
        } catch (InternalException e) {
            logger.error("Failed to create aws client", e);
        }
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

//    public Future<Void> publishVerticleRecord(String host, int port) {
//        Record record = HttpEndpoint.createRecord(getFQNVerticle(), true, host, port, "/", null)
//                .setType(getFQNVerticle());
//        return publishRecord(record);
//    }
//
//    private void initializeTracing() {
//        tracer = Tracing.init(getVerticleName());
//    }
//
//    private void finializeTracing() {
//        tracer.close();
//    }



    /**
     * Publish a service with record.
     *
     * @return async result
     */
//    private Future<Void> publishRecord(Record record) {
//        if (discovery == null) {
//            try {
//                start();
//            } catch (Exception e) {
//                throw new IllegalStateException("Cannot create discovery service");
//            }
//        }
//
//        Future<Void> future = Future.future();
//        // publish the service
//        discovery.publish(record, ar -> {
//            if (ar.succeeded()) {
//                registeredRecords.add(record);
//                logger.info("Service <" + ar.result().getName() + "> published");
//                future.complete();
//            } else {
//                future.fail(ar.cause());
//            }
//        });
//
//        return future;
//        future.complete();
//        return future;
//    }

    protected void badGateway(Throwable ex, RoutingContext context) {
        ex.printStackTrace();
        context.response()
                .setStatusCode(502)
                .putHeader("content-type", "application/json")
                .end(new JsonObject().put("error", "bad_gateway")
                        //.put("message", ex.getMessage())
                        .encodePrettily());
    }
}
