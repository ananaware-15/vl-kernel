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
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * The class for MessageClientBase that has common methods for rx and non-rx message client
 */
public class MessageClientBase {
    protected final ContextLogger logger;
    protected final MPFConfigRetriever mpfConfigRetriever;
    protected final KafkaProducer kafkaProducer;
    protected final HeadersInternalRequestHeaderV2 header;
    protected final MPFS3Helper mpfs3Helper;
    protected final ModuleContext moduleContext;

    /**
     * The constructor for MessageClientBase
     * @param logger    - logger
     * @param header    - internal header
     * @param moduleContext    - the module context
     */
    public MessageClientBase(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                             ModuleContext moduleContext) {
        this.logger = logger;
        this.mpfConfigRetriever = MPFConfigRetrieverRegistry.getTlMpfConfigRetriever();
        this.header = header;
        this.kafkaProducer = ProducerRegistry.getInstance().getKafkaProducer();
        this.mpfs3Helper = new MPFS3HelperImpl(logger, moduleContext);
        this.moduleContext = moduleContext;
    }

    /**
     * The general method to publish Fact, which can be used by both rx and nonRx message client
     * @param messageType   - message type
     * @param payload       - payload
     * @return              - Completable
     */
    public synchronized Completable publishFactBase(String messageType, TLObject payload) {
        System.out.println("publishFactBase: " + Thread.currentThread().getName());

        if (StringUtils.isEmpty(messageType) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return kafkaProducer.rxBeginTransaction()
                .andThen(Completable.defer(() -> {
                    return NotificationMessageUtils
                            .createFactMessageInternal(MessageUtils.createDNPMessageHeader(header), messageType, payload)
                            .flatMapCompletable(messageInternal -> {
                                return sendKafkaMessage(messageInternal);
                            });
                }));
    }

    /**
     * The general method to start a message processing, which can be used by both rx and nonRx message client
     * @param messageType       - message type
     * @param payload           - payload
     * @param messageService    - message service
     * @return                  - Completable
     */
    public Completable startProcessingBase(String messageType, TLObject payload, String messageService) {
        System.out.println("startProcessingBase" + Thread.currentThread().getName());

        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return kafkaProducer.rxBeginTransaction()
                .andThen(Completable.defer(() -> {
                 return DeciderMessageUtils
                            .createStartMessageInternal(MessageUtils.createDNPMessageHeader(header),
                                    messageType, messageService, payload)
                         .flatMapCompletable(messageInternal -> {
                             return sendKafkaMessage(messageInternal);
                         });
                }));
    }

    private Completable sendKafkaMessage(MessageInternal messageInternal) {
        System.out.println("sendKafkaMessage");

        return mpfs3Helper.saveMPFMessageToS3(messageInternal)
                .flatMap(MessageUtils::getKafkaProducerRecord)
                .flatMap(kafkaProducer::rxSend)
                .flatMapCompletable(recordMetadata -> {
                    System.out.println("sendKafkaMessage flatMapCompletable");

                    logger.info("Sending offsets to the given topic/partition.");
                    // TODO-S1.5 The transactional producer will handle all messages coming in between
                    //  rxBeginTransaction and the rxCommitTransaction calls. Any failure in between
                    //  will result in an aborted transaction.
                    RecordMetadata record = (RecordMetadata) recordMetadata;
                    Map<TopicPartition, OffsetAndMetadata> consumerOffsetsMap = new HashMap<>();
                    consumerOffsetsMap.put(new TopicPartition(record.getTopic(), record.getPartition()),
                            new OffsetAndMetadata(record.getOffset(), ""));

                    return mpfConfigRetriever.getConfigForAppMesssageInfo(moduleContext.getAppName())
                        .flatMap(messageAppInfo -> Single.just(messageAppInfo.getMessagePipelineList()))
                        .toObservable()
                        .flatMapIterable(messagePipelines -> messagePipelines)
                        .map(MessagePipeline::getMessagePipelineName)
                        .firstOrError()
                        .flatMapCompletable(groupName -> {
                            // TODO Change to debug after testing
                            logger.info("ConsumerGroupName: " + groupName);
                            kafkaProducer.getDelegate().unwrap().sendOffsetsToTransaction(consumerOffsetsMap, groupName);
                            logger.info("Offsets sent. " + consumerOffsetsMap
                                    + ", topic: " + record.getTopic()
                                    + ", partition: " + record.getPartition()
                                    + ", offset: " + record.getOffset());
                            // TODO-S2 The producer will send updated offsets to the given topic/partition
                            //  group for this transaction based on the received record metadata from the
                            //  send calls. It will be done atomically with the
                            //  kafkaProducer call below. The consumer should not commit manually.
                            return kafkaProducer.rxCommitTransaction()
                                    .doOnError(th -> {
                                        logger.error("rxCommitTransaction error: " + th);
                                    })
                                    .doOnComplete(() -> {
                                        logger.info("rxCommitTransaction completed.");
                                    });
                                }
                        ).doOnError(th -> {
                                System.out.println("sendKafkaMessage doOnError");
                                logger.error("mpfConfigRetriever error: " + th);
                        })
                        .doOnComplete(() -> {
                            System.out.println("sendKafkaMessage doOnComplete");
                            logger.info("mpfConfigRetriever completed.");
                        });
                })
                // TODO fix me
                .doOnError(error -> {
                    logger.info("Aborting the transaction due to error: " + error);
                    kafkaProducer.rxAbortTransaction()
                            .doOnError(th -> {
                                logger.error("rxAbortTransaction error: " + th);
                            })
                            .doOnComplete(() -> {
                                logger.info("rxAbortTransaction completed.");
                            }).subscribe();
                });
    }
}
