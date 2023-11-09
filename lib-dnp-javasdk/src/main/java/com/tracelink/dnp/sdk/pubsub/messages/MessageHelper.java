package com.tracelink.dnp.sdk.pubsub.messages;

import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

public class MessageHelper {

    private static final String SEQUENCE_NUMBER = "_sequenceNumber";
    private static final ConcurrentMap<String, AtomicLong> ADDRESS_SEQUENCE_MAP = Maps.newConcurrentMap();

    /**
     * Get the sequence number.
     *
     * @param data - Message data
     * @return Sequence number, or 0 if not set
     */
    public static long getSequenceNumber(JsonObject data) {
        return Optional.ofNullable(data)
                .map(d -> d.getLong(SEQUENCE_NUMBER, 0L))
                .orElse(0L);
    }

    /**
     * Set the sequence number to the next in the sequence.
     *
     * @param address - Message address
     * @param data    - Message data
     * @return The given message data
     */
    public static JsonObject setSequenceNumberNext(String address, JsonObject data) {
        AtomicLong seq = ADDRESS_SEQUENCE_MAP.computeIfAbsent(address, addr -> new AtomicLong());
        return data.put(SEQUENCE_NUMBER, seq.incrementAndGet());
    }

    /**
     * Remove the sequence number from the message data.
     *
     * @param data - Message data
     * @return The given message data
     */
    public static JsonObject removeSequenceNumber(JsonObject data) {
        data.remove(SEQUENCE_NUMBER);
        return data;
    }
}
