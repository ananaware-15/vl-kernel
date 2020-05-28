/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetriever;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Single;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

public class MessageUtils {

    public static Single<String> getPayloadSchemaNameForMessageType(String messageType) {
        return TLMPFConfigRetrieverRegistry.getTlMpfConfigRetriever().getConfigForMessageType(messageType)
                .map(MessageType::getPayloadSchemaName);
    }

    public static Single<KafkaProducerRecord> getKafkaProducerRecord(MessageInternal messageInternal) {
        MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
        if (mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.FACT)) {
            return TLMPFConfigRetrieverRegistry.getTlMpfConfigRetriever().getConfigForMessageType(mpfHeaderInternal.getInputMessageType())
                    .map(MessageType::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                    .map(topic -> KafkaProducerRecord
                            .create(topic, Json.encode(messageInternal)
                                    .orElseThrow(err -> new IllegalStateException(err))));
        } else {
            return TLMPFConfigRetrieverRegistry.getTlMpfConfigRetriever().getConfigForMessageService(mpfHeaderInternal.getDestinationMessageService())
                    .map(MessageService::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                    .map(topic -> KafkaProducerRecord
                            .create(topic, Json.encode(messageInternal)
                                    .orElseThrow(err -> new IllegalStateException(err))));
        }
    }

    // TODO Check if DNPMessageHeaderInternal can be totally replaced by HeadersInternalRequestHeaderV2 ?
    public static HeadersInternalRequestHeaderV2 getHeadersFromMessage(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        HeadersInternalRequestHeaderV2 headerV2 = new HeadersInternalRequestHeaderV2();

        HeaderContextV2 contextV2 = new HeaderContextV2();
        contextV2.setAppName(dnpMessageHeaderInternal.getAppName());
        contextV2.setOwnerId(dnpMessageHeaderInternal.getOwnerId());

        headerV2.setContext(contextV2);
        headerV2.setLicensePlate(dnpMessageHeaderInternal.getLicensePlate());
        headerV2.setDataspace(dnpMessageHeaderInternal.getDataSpace());
        headerV2.setLocalizationCode(dnpMessageHeaderInternal.getLocalizationCode());

        return headerV2;
    }

    public static DNPMessageHeaderInternal createDNPMessageHeader(HeadersInternalRequestHeaderV2 headerV2) {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        HeaderContextV2 contextV2 = headerV2.getContext();

        //TODO Networkobject id and authz token？
        dnpMessageHeaderInternal.setOwnerId(contextV2.getOwnerId());
        dnpMessageHeaderInternal.setAppName(contextV2.getAppName());
        dnpMessageHeaderInternal.setLicensePlate(headerV2.getLicensePlate());
        dnpMessageHeaderInternal.setDataSpace(headerV2.getDataspace());
        dnpMessageHeaderInternal.setLocalizationCode(headerV2.getLocalizationCode());
        return dnpMessageHeaderInternal;
    }
}
