/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

/**
 * Base MPF payload object to be implemented by any supported version's messages.
 * Created by alyman on 27Oct2021
 */
public interface MPFPayloadBase {
    /**
     * Sets owner ID on the base payload object and returns itself.
     *
     * @param ownerId owner ID
     * @return base payload object
     */
    MPFPayloadBase withOwnerId(String ownerId);
}
