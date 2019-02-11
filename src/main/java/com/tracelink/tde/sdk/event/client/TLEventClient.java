package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import io.reactivex.Single;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.concurrent.TimeUnit;


public class TLEventClient implements Events {
    /*
     * Context we will get
     * Add in method signature
     * Event Header in the context
     * Extract it
     * set the delivery options in the header and send the the options with the payload
     * Try catch with error handling
     */

    // TODO Handling Routing Logic

    private Vertx vertx;
    //private JaegerTracer tracer;

    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
    }

    @Override
    public Single<TLObject> send(String address, Context context, TLObject tlObject) {
        TLObject response;
        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject));
        sender.subscribe(

        )



        //response = (TLObject) sender.blockingGet().body();

//        return response;

    }

    @Override
    public Single<TLObject> sendReactive(String address, Context context,TLObject tlObject) {

        String headerStr = Json.encode(context.eventHeaders());
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);

        return vertx.eventBus().rxSend(address, Json.encode(tlObject),options)
                .subscribeOn(RxHelper.scheduler(vertx.getDelegate()))
                .timeout(10, TimeUnit.MILLISECONDS)
                .retry()
                .map(msg -> (TLObject) msg.body())
                .doOnError(Throwable::getMessage);
    }
}
