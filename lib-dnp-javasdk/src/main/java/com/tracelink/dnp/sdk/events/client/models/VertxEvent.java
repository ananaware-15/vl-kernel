package com.tracelink.dnp.sdk.events.client.models;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.models.TLJsonObject;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.JsonObject;

public class VertxEvent {

    private String topic;
    private String prefix;
    private DeliveryOptions deliveryOptions;
    private JsonObject payload;

    public VertxEvent() {
    }

    /**
     * Vertx event constructor
     * @param topicDelivery - Intermediate model to get topic and delivery options
     * @param payload - JsonObject of payload
     */
    public VertxEvent(TopicAndDeliveryOptions topicDelivery, JsonObject payload) {
        this.prefix = topicDelivery.prefix();
        this.topic = topicDelivery.topic();
        this.deliveryOptions = topicDelivery.deliveryOptions();
        this.payload = payload;
    }

    /**
     * Vertx event constructor
     * @param topicDelivery - Intermediate model to get topic and delivery options
     * @param payload - JsonObject of payload
     */
    public VertxEvent(TopicAndDeliveryOptions topicDelivery, TLObject payload) {
        this(topicDelivery, payload instanceof TLJsonObject
                ? JsonObject.mapFrom(((TLJsonObject) payload).getMap())
                : JsonObject.mapFrom(payload));
    }

    /**
     * Vertx event constructor
     * @param topicDelivery - Intermediate model to get topic and delivery options
     * @param payload - JsonObject of payload
     */
    public VertxEvent(TopicAndDeliveryOptions topicDelivery, String payload) {
        this(topicDelivery, new JsonObject(payload));
    }

    public String topic() {
        return topic;
    }

    public String prefix() {
        return prefix;
    }

    public DeliveryOptions deliveryOptions() {
        return deliveryOptions;
    }

    public JsonObject payload() {
        return payload;
    }
}
