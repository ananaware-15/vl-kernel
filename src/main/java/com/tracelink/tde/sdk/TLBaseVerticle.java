package com.tracelink.tde.sdk;

import com.tracelink.tde.sdk.event.client.TLEventClient;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.ext.web.RoutingContext;
//import io.vertx.servicediscovery.Record;

public abstract class TLBaseVerticle extends AbstractVerticle {

    protected final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
//    protected TLConfigRetriever tlConfigRetriever;
//    protected JaegerTracer tracer;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return String.format("%s:%s", namespace, getVerticleName());
    }



    @Override
    public void start(io.vertx.core.Future<Void> startFuture) throws Exception {

//        initializeTracing();
//
//        tlEventClient = new TLEventClient(vertx, tracer);
//        tlConfigRetriever = new TLConfigRetriever(vertx);
//        tlConfigRetriever.initialize();
//        tlConfigRetriever.rxGetConfig()
//                .doOnSuccess(x -> logger.info(x.encodePrettily()))
//                .subscribe();

        initializeDelegates();

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
        vertx.executeBlocking((future) -> registerConsumers(future), false, (rslt) -> {
            if (rslt.succeeded()) {
                run();
            }
            startFuture.complete();
        });


    }

    @Override
    public void stop(io.vertx.core.Future<Void> future) throws Exception {
        unRegisterConsumers();
        stopDelegates();
        future.complete();
//        finializeTracing();
    }

    protected abstract void run();

    protected abstract void stopDelegates() throws Exception;

    protected abstract void initializeDelegates();

    public abstract void unRegisterConsumers();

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
