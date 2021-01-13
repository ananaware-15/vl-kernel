/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.MpfConsumerGoodies;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;

import io.reactivex.Maybe;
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
     * @param contextMaybe            Context with just the minimum required to retrieve from S3, stored in a Maybe
     * @param goodies       - good stuff
     * @return a Single message internal from s3.
     */
    Single<MessageInternal> getMPFMessageFromS3(MPFKafkaMessageInternal mpfKafkaMessageInternal,
                                                Maybe<TLContext> contextMaybe, MpfConsumerGoodies goodies);

    /**
     * Saves the given MPF Message to s3.
     *
     * @param messageInternal the internal s3 message to store.
     * @return a Single containing the put object response as a string
     */
    Single<MPFKafkaMessageInternal> saveMPFMessageToS3(MessageInternal messageInternal);
}
