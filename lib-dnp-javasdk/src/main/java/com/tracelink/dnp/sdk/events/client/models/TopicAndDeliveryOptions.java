package com.tracelink.dnp.sdk.events.client.models;

import io.vertx.core.eventbus.DeliveryOptions;

public class TopicAndDeliveryOptions {

    private String topic;
    private String prefix;
    private DeliveryOptions deliveryOptions;

    public TopicAndDeliveryOptions() {
    }

    /**
     *
     * @param topic             - The event topic(name)
     * @param prefix            - The prefix for event bus address
     * @param deliveryOptions   - Event bus deliveryOptions
     */
    public TopicAndDeliveryOptions(String topic, String prefix, DeliveryOptions deliveryOptions) {
        this.prefix = prefix;
        this.topic = topic;
        this.deliveryOptions = deliveryOptions;
    }

    public String prefix() {
        return prefix;
    }

    public String topic() {
        return topic;
    }

    public DeliveryOptions deliveryOptions() {
        return deliveryOptions;
    }
}
