package com.tracelink.dsnp.kernal;

import com.tracelink.ade.sdk.config.TLConfigRetriever;
import com.tracelink.ade.sdk.http.HttpMixin;
import com.tracelink.ade.sdk.http.HttpTrait;
import com.tracelink.dsnp.kernal.utils.Runner;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.ext.dropwizard.MetricsService;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.ext.healthchecks.Status;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import com.tracelink.ade.sdk.TLBaseVerticle;
import io.vertx.reactivex.ext.web.RoutingContext;

/**
 * @author schitnis on 2019-01-31
 */
public  class TLKernalVerticalImpl extends TLBaseVerticle {
    protected static final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);
    private boolean started=true;

    TLConfigRetriever tlConfigRetriever=null;

    protected String getVerticleName() {
        return "TLKernalVertical";
    }

    protected void run() {
        logger.info(getVerticleName());
    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {

    }

    @Override
    public void start(io.vertx.core.Future<Void> startFuture) throws Exception {


        // TODO load configs


        tlConfigRetriever = new TLConfigRetriever(vertx);
        tlConfigRetriever.initialize();
        tlConfigRetriever.rxGetConfig()
                      .doOnSuccess(x -> logger.info(x.encodePrettily()))
                        .subscribe();

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers

        startServer();


    }

    public static void main(String args[])
    {
        Runner.runClusteredExample(TLKernalVerticalImpl.class);

    }

}
