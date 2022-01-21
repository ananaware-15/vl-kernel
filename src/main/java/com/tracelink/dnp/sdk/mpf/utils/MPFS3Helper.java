/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;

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
    Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                MPFContextReqsCarrier contextReqs,
                                                Timer.Sample sample);

    /**
     * Retrieves the MPF Message from s3.
     *
     * @param mpfKafkaMessageInternal kafka message containing s3 metadata and header info.
     * @param mpfs3Client             the mpfs3Client
     * @param sample                  the timer sample
     * @return a Single message internal from s3.
     */
    Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                MPFS3Client mpfs3Client,
                                                Timer.Sample sample);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @param contextReqs     context reqs
     * @return a Single containing the put object response as a string
     */
    Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                       Timer.Sample sample, MPFContextReqsCarrier contextReqs);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @param sample          the timer sample
     * @param mpfs3Client     the mpfs3Client
     * @return a Single containing the put object response as a string
     */
    Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal,
                                                       Timer.Sample sample,
                                                       MPFS3Client mpfs3Client);
}
