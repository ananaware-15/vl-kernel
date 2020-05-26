/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

public class TLMPFConfigRetrieverRegistry {

    private static TLMPFConfigRetriever tlmpfConfigRetriever = null;

    public static TLMPFConfigRetriever getTlmpfConfigRetriever() {
        return tlmpfConfigRetriever;
    }

    public static synchronized void setTlmpfConfigRetriever(TLMPFConfigRetriever tlmpfConfigRetriever) {
        TLMPFConfigRetrieverRegistry.tlmpfConfigRetriever = tlmpfConfigRetriever;
    }
}
