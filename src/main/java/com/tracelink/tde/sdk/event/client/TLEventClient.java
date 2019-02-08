package com.tracelink.tde.sdk.event.client;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

public class TLEventClient extends AbstractVerticle {

    private Vertx vertx;

    public TLEventClient() {
        this.vertx  = Vertx.vertx();
    }

    /** Up for debate
     * Do we use Single or do we use Observable
     * it is convenient to use the Single type - When a stream is known to hold exactly one element,
     * If we are sending infinite Stream then Better to user Observable
     * Or Do we hold both
     * We can use Completable if we are expecting no elements
     * Do We Subscribe as well if using Observable ???? if the handler is expecting to recieve a message
     */


    public Single<String> sendEventV1(String eventName, String eventPayload) {

        DeliveryOptions options = new DeliveryOptions();
        return vertx.eventBus().<String>rxSend(eventName, eventPayload, options)
                .map(Message::body);

    }




}
