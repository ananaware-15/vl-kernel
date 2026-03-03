/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;

/**
 * Message adapter for version separation.
 * Implement this class to support a new version.
 * Holds all the version-specific implementation.
 * Created by alyman on 27Oct2021
 */
public interface MessageAdapter {

    /**
     * Captures the kafka throttle metric. How long it took to process the kafka message.
     * Processing end time - processing start time.
     *
     */
    void captureKafkaThrottleMetric();

    /**
     * Uploads the list of messages to their appropriate s3 buckets. Returns the list of messages
     * paired with the corresponding S3 Object ID's.
     *
     * @param mpfMessages the list of messages to upload.
     * @return a map of mpf message and s3 id.
     */
    Single<Map<String, MPFPayloadBase>> uploadMessagesToS3(List<MPFPayloadBase> mpfMessages);

    /**
     * Uploads a single message to S3.
     *
     * @param message Message to upload
     * @return Pair of the S3 ID and the message that was uploaded
     */
    Single<Pair<String, MPFPayloadBase>> uploadMessageToS3(MPFPayloadBase message);

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param mpfMessages map of s3 object ID and mpf payload.
     * @param config      kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of triples of topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    Single<List<KafkaOutboundMessageWrapper>> createKafkaMessages(Map<String, MPFPayloadBase> mpfMessages,
                                                                  MPFKafkaConfig config);

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param s3ObjectId S3 object ID for the message
     * @param message    Message to be published to Kafka
     * @param config     kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of kafka wrapper object containing topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    Single<KafkaOutboundMessageWrapper> createKafkaMessage(String s3ObjectId, MPFPayloadBase message,
                                                           MPFKafkaConfig config);

    /**
     * Determines if the message should be skipped.
     *
     * @return value stored for determining if the message should be skipped.
     */
    Single<Boolean> shouldMessageBeSkipped();

    /**
     * Determines if the message should be skipped.
     *
     * @param skipMessageStateCheck Indicate if the message state duplicate check should be skipped
     * @return value stored for determining if the message should be skipped.
     */
    Single<Boolean> shouldMessageBeSkipped(boolean skipMessageStateCheck);

    /**
     * Retrieve app name from message service of the incoming message
     *
     * @return application name from message service of incoming message
     */
    String getAppNameFromService();

    /**
     * Sets the value stored for determining if the message should be skipped.
     *
     * @param skipMessage value to be stored for determining if the message should be skipped.
     */
    void setSkipMessage(boolean skipMessage);

    /**
     * Sets a variable ont he adapter if there is a transaction workflow involved and the config cannot be obtained
     * so its unknown if the application can/should process this message.
     *
     * @param shouldBeSet true if config cannot be determined
     */
    void setInconclusiveTransactionConfig(boolean shouldBeSet);

    /**
     * Tells application logic if the message adapter for a transaction workflow has a config that couldn't be
     * retrieved due to system instability or other unexpected factors.
     *
     * @return true if config cannot be determined
     */
    boolean isInconclusiveTransactionConfig();

    /**
     * Get the messageProcessingId of the input message.
     *
     * @return Message Processing ID
     */
    String getMessageProcessingId();

    /**
     * Getter for the input message type.
     *
     * @return input message type
     */
    String getMessageType();

    /**
     * Getter for destination message service.
     *
     * @return destination message service
     */
    String getMessageService();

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
     * Getter for application owner for default message handler.
     *
     * @return owner id for default message handler.
     */
    String getDefaultMessageHandlerOwner();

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
     * Clones the message payload.
     *
     * @return cloned message payload
     */
    MPFPayloadBase cloneMessage();

    /**
     * Getter for the message payload.
     *
     * @return message payload
     */
    MPFPayloadBase getMessage();

    /**
     * Return the message that should be sent to the DLQ when the incoming message fails.
     * Update the incoming message to indicate that it failed.
     *
     * @param error     Error that cause the incoming message to fail.
     * @param config    MPFKafkaConfig for pipeline
     * @return the message that should be sent to the DLQ when the incoming message fails.
     */
    Single<MPFPayloadBase> updateAndReturnMessageForError(Throwable error, MPFKafkaConfig config);

    /**
     * Checks if the message has a transaction attached.
     *
     * @return true is transaction object id is not null
     */
    boolean hasTransactionObjectId();

    /**
     * Checks if the message has a transaction with SUCCESS status attached.
     *
     * @return true if completed transaction
     */
    boolean hasCompletedTransactionWorkflow();

    /**
     * Processes message for the processor.
     * Builds the required message object to send to the given processor.
     *
     * @param payload   message payload
     * @param processor processor to send message to
     * @return list of response payload objects
     */
    Single<List<MPFPayloadBase>> processMessage(MPFPayloadBase payload, TLMessageProcessor processor);

    /**
     * Retrieve the message payload from s3 and assigns it to a member variable on the adapter.
     *
     * @return Completable
     */
    Completable retrievePayload();

    /**
     * Get the moduleContext for this adapter.
     *
     * @return ModuleContext
     */
    ModuleContext getModuleContext();

    /**
     * Get the MPFS3Helper for this adapter.
     *
     * @return MPFS3Helper
     */
    MPFS3Helper getMpfS3Helper();

    /**
     * Get messageStateToUpdate
     *
     * @return messageStateToUpdate
     */
    MPFMessageStateHolder getMessageStateToUpdate();

    /**
     * Setting message state of incoming message or its parent to Error
     */
    void setErrorMessageState();

    /**
     * Set the message state in memcached based on the state value in the adapter
     *
     * @return Completable
     */
    Completable setMessageStateInMemcached();

    /**
     * Get the context associated with the message.
     *
     * @return TLCOntext
     */
    TLContext getContext();
}
