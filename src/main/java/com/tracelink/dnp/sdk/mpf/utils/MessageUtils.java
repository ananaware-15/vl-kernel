/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetriever;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetrieverRegistry;
import io.reactivex.Single;

public class MessageUtils {


    protected static Single<String> getPayloadSchemaNameForMessageType(String messageType) {
        TLMPFConfigRetriever tlmpfConfigRetriever = TLMPFConfigRetrieverRegistry.getTlmpfConfigRetriever();
        return tlmpfConfigRetriever.getConfigForMessageType(messageType)
                .map(MessageType::getPayloadSchemaName);
    }

}
