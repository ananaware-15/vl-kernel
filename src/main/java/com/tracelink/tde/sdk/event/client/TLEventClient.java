package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.sdk.context.DefaultEventHeaders;
import io.reactivex.Single;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import java.lang.reflect.*;
import java.util.Optional;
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

    // TODO Handling Routing Logic

    private Vertx vertx;
    //private JaegerTracer tracer;


    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
    }



    private Single<TLObject> internalSend(String address, Context context, TLObject tlObject, Optional<Boolean> reactive) {

        DeliveryOptions options = new DeliveryOptions();
        DefaultEventHeaders headers = (DefaultEventHeaders) context.eventHeaders();

        // this is wrong options.setHeaders((MultiMap) headers);
        if (reactive.isPresent())
            return vertx.eventBus().rxSend(address, Json.encode(tlObject),options).map(msg -> (TLObject) msg.body());

        else {

            AtomicReference<Object> response = new AtomicReference<>();

            synchronized (response) {
                Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject));
                sender.subscribe(emitter -> {
                    response.set(emitter.body());
                    synchronized (response) {
                        response.notify();
                    }
                });
                try {
                    response.wait();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }

            return response;
        }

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

        return internalSend(address, context, tlObject, Optional.of(true));
    }

}
