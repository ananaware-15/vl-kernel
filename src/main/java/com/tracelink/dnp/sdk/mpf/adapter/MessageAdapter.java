/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.List;

import io.reactivex.Single;

/**
 * Created by alyman on 27Oct2021
 */
public interface MessageAdapter {

    Single<MessageAdapter> init();

    /**
     * Captures the kafka throttle metric. How long it took to process the kafka message.
     * Processing end time - processing start time.
     *
     * @return this message adapter to allow processing to continue
     */
    Single<MessageAdapter> captureKafkaThrottleMetric();

    /**
     * Uploads the list of messages to their appropriate s3 buckets. Returns the list of messages
     * paired with the corresponding S3 Object ID's.
     *
     * @param mpfMessages the list of messages to upload.
     * @return a list of pairs of mpf message and s3 id.
     */
    Single<List<Pair<MPFPayloadInterface, String>>> uploadTos3(List<MPFPayloadInterface> mpfMessages);

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param mpfMessages pair of mpf payload and s3 object ID.
     * @param config kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of triples of topic names and kafka json messages and message type.
     *         message type will be used to check for an error message.
     */
    Single<List<Triple<String, String, String>>> createMpfKafkaMessage(List<Pair<MPFPayloadInterface, String>> mpfMessages,
                                                                       MPFKafkaConfig config);
    boolean skipMessage();
    void setSkipMessage(boolean skipMessage);
    String getInputMessageType();
    String getDestinationMessageService();
    MPFMessageClass getMessageClass();
    String getContextualOwner();
    ContextLogger getMessageLogger();
    String getS3ObjectId();
    void setConsumedTime();
    MPFPayloadInterface cloneMessage();
    MPFPayloadInterface getMessage();
    void setInputMessageTypeForError(String inputMessageType);
    Single<List<MPFPayloadInterface>> processMessage(MPFPayloadInterface payload, TLMessageProcessor processor);
}
