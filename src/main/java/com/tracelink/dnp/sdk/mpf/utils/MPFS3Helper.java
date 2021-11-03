/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * Interface for providing s3 support for MPF.
 * <p>
 * Created 10JUN2020
 *
 * @author jlaske
 */
public interface MPFS3Helper {

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param s3ObjectId  s3 id of object to get
     * @param headersV2   headers internal request object
     * @param contextReqs Required objects to create a context
     * @param dnpHeaders  dnp headers object
     * @param sample      the timer sample
     * @return json string of object retrieved from s3
     */
    Single<String> getMPFMessageFromS3(String s3ObjectId, HeadersInternalRequestHeaderV2 headersV2,
                                       MPFContextReqsCarrier contextReqs, DNPMessageHeaderInternal dnpHeaders,
                                       Timer.Sample sample);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @return a Single containing the put object response as a string
     */
    @Deprecated
    //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    // this should be removed.
    Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                       Timer.Sample sample);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messagePayloadJson    message payload json to store in s3
     * @param messageHeaderInternal dnp header object
     * @param messageProcessingId   message processing ID
     * @param version               version of the object being stored
     * @param sample                timer sample
     * @return s3 id of the object that was stored
     */
    Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                      DNPMessageHeaderInternal messageHeaderInternal,
                                      String messageProcessingId, int version,
                                      Timer.Sample sample);
}
