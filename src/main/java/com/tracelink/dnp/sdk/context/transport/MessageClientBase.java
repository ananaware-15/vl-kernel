/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetriever;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import io.reactivex.Completable;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.StringUtils;

public class MessageClientBase {
    protected final ContextLogger logger;
    protected final TLMPFConfigRetriever tlmpfConfigRetriever;
    protected final KafkaProducer kafkaProducer;
    protected final HeadersInternalRequestHeaderV2 header;

    public MessageClientBase(ContextLogger logger, HeadersInternalRequestHeaderV2 header) {
        this.logger = logger;
        this.tlmpfConfigRetriever = TLMPFConfigRetrieverRegistry.getTlMpfConfigRetriever();
        this.header = header;
        this.kafkaProducer = ProducerRegistry.getInstance().getKafkaProducer();
    }

    public Completable publishFactBase(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return NotificationMessageUtils
                .createFactMessageInternal(MessageUtils.createDNPMessageHeader(header), messageType, payload)
                .flatMap(MessageUtils::getKafkaProducerRecord)
                .flatMap(kafkaProducer::rxSend)
                .ignoreElement();
    }

    public Completable startProcessingBase(String messageType, TLObject payload, String messageService) {
        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) ||payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return DeciderMessageUtils
                .createStartMessageInternal(MessageUtils.createDNPMessageHeader(header),
                        messageType, messageService, payload)
                .flatMap(MessageUtils::getKafkaProducerRecord)
                .flatMap(kafkaProducer::rxSend)
                .ignoreElement();
    }
}
