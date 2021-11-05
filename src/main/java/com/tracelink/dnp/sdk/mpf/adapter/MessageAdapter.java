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
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.List;

import io.reactivex.Single;

/**
 * Message adapter for version separation.
 * Implement this class to support a new version.
 * Created by alyman on 27Oct2021
 */
public interface MessageAdapter {

    /**
     * Initialize the message adapter.
     *
     * @return the initialized message adapter.
     */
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
    Single<List<Pair<MPFPayloadInterface, String>>> uploadToS3(List<MPFPayloadInterface> mpfMessages);

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param mpfMessages pair of mpf payload and s3 object ID.
     * @param config      kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of triples of topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    Single<List<Triple<String, String, String>>> createMpfKafkaMessage(
            List<Pair<MPFPayloadInterface, String>> mpfMessages,
            MPFKafkaConfig config);

    /**
     * Determines if the message should be skipped.
     *
     * @return value stored for determining if the message should be skipped.
     */
    boolean skipMessage();

    /**
     * Sets the value stored for determining if the message should be skipped.
     *
     * @param skipMessage value to be stored for determining if the message should be skipped.
     */
    void setSkipMessage(boolean skipMessage);

    /**
     * Getter for the input message type.
     *
     * @return input message type
     */
    String getInputMessageType();

    /**
     * Getter for destination message service.
     *
     * @return destination message service
     */
    String getDestinationMessageService();

    /**
     * Getter for message class.
     *
     * @return message class
     */
    MPFMessageClass getMessageClass();

    /**
     * Getter for contextual owner.
     *
     * @return contextual owner
     */
    String getContextualOwner();

    /**
     * Getter for message logger.
     *
     * @return message logger
     */
    ContextLogger getMessageLogger();

    /**
     * Getter for s3 object ID.
     *
     * @return s3 object ID
     */
    String getS3ObjectId();

    /**
     * Setter for consumed time.
     * Time the message started processing.
     */
    void setConsumedTime();

    /**
     * Clones the message payload.
     *
     * @return cloned message payload
     */
    MPFPayloadInterface cloneMessage();

    /**
     * Getter for the message payload.
     *
     * @return message payload
     */
    MPFPayloadInterface getMessage();

    /**
     * Setter for input error message type.
     *
     * @param inputMessageType input message type
     */
    void setInputMessageTypeForError(String inputMessageType);

    /**
     * Processes message for the processor.
     * Builds the required message object to send to the given processor.
     *
     * @param payload   message payload
     * @param processor processor to send message to
     * @return list of response payload objects
     */
    Single<List<MPFPayloadInterface>> processMessage(MPFPayloadInterface payload, TLMessageProcessor processor);
}
