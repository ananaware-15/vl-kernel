/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;

import javax.annotation.Nonnull;

public class MPFErrorHandlingUtil {
    public static MPFInternalServerErrorException createMPFInternalServerError(@Nonnull Throwable throwable) {
        return new MPFInternalServerErrorException(throwable.getMessage(), throwable);
    }

    public static MPFInternalServerErrorException createMPFInternalServerError(String errMsg,
                                                                               @Nonnull Throwable throwable) {
        return new MPFInternalServerErrorException(errMsg, throwable);
    }
}
