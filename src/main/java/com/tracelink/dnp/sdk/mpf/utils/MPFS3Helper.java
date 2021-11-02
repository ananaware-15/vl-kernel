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
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @param contextReqs             Required objects to create a context
     * @param sample                  the timer sample
     * @return a Single message internal from s3.
     */
    Single<MessageInternal> getMPFMessageFromS3(String s3ObjectId, HeadersInternalRequestHeaderV2 headersV2,
                                                MPFContextReqsCarrier contextReqs, DNPMessageHeaderInternal dnpHeaders,
                                                Timer.Sample sample);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @return a Single containing the put object response as a string
     */
    @Deprecated //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    // this should be removed.
    Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                       Timer.Sample sample);

    Single<String> saveMPFMessageToS3(String messagePayloadJson,
                                      DNPMessageHeaderInternal messageHeaderInternal,
                                      String messageProcessingId, int version,
                                      Timer.Sample sample);
}
