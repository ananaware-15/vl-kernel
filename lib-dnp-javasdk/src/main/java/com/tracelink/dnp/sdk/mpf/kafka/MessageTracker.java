package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Set;

public class MessageTracker {

    private int pendingHandlerCounter = -1;
    private Set<TLMessageProcessor> messageProcessors;
    private final Pair<String, String> messageProcessingIdTypePair;

    private boolean isSkipped;

    public MessageTracker(Pair<String, String> messageProcessingIdTypePair) {
        this.messageProcessingIdTypePair = messageProcessingIdTypePair;
    }

    public Set<TLMessageProcessor> getHandlers() {
        return messageProcessors;
    }

    public void setHandlers(Set<TLMessageProcessor> messageProcessors) {
        this.messageProcessors = messageProcessors;
    }

    public int getPendingHandlerCounter() {
        return pendingHandlerCounter;
    }

    public void setPendingHandlerCounter(int pendingHandlerCounter) {
        this.pendingHandlerCounter = pendingHandlerCounter;
    }

    public Pair<String, String> getMessageProcessingIdTypePair() {
        return messageProcessingIdTypePair;
    }

    public boolean isSkipped() {
        return isSkipped;
    }

    public void setSkipped(boolean skipped) {
        isSkipped = skipped;
    }

}
