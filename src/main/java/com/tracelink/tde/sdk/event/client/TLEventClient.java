package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Events;
import io.reactivex.*;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.MessageProducer;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.servicediscovery.types.MessageSource;

import java.util.concurrent.atomic.AtomicReference;

public class TLEventClient implements Events {

    Vertx vertx;

    public TLEventClient(Vertx vertx) {
        this.vertx = vertx;
    }

    @Override
    public TLObject send(String address, TLObject tlObject) {

        AtomicReference<Object> response = new AtomicReference<>(null);
        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject));
        sender.doOnSuccess(

        )
        response.set();
        return Json.decodeValue((String) response.get(), TLObject.class);


    }

    @Override
    public Observable<TLObject> sendReactive(String s, TLObject tlObject) {
        Single<Message<Object>> sender = vertx.eventBus().rxSend(s, Json.encode(tlObject));
        Observable<Message<Object>> observable =  sender.toObservable();
        observable.subscribe(emitter -> {
            emitter.
        });
        return observable;
    }
}
