package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.MessageProducer;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.servicediscovery.types.MessageSource;

import java.util.concurrent.atomic.AtomicReference;

public class TLEventClient implements Events {
    /*
     * Context we will get
     * Add in method signature
     * Event Header in the context
     * Extract it
     * set the delivery options in the header and send the the options with the payload
     * Try catch with error handling
     */

    private Vertx vertx;
    //private JaegerTracer tracer;


    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
    }

    @Override
    public TLObject send(String address, Context context, TLObject tlObject) {

        TLObject response;

        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject));
        response = (TLObject) sender.blockingGet().body();

        return response;

    }

    @Override
    public Single<TLObject> sendRx(String address, Context context,TLObject tlObject) {
        TLObject response;

        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject));
        sender.doOnSuccess()
        response = (TLObject) sender.blockingGet().body();

        return response;
    }

}
