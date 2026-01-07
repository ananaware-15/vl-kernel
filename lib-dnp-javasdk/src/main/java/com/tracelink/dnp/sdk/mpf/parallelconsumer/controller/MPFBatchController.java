/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.controller;

import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.micrometer.common.util.StringUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Controller uses for batch processing with PC.
 *<p>
 * Created by Alex Stucki on 18JUL2025
 */
public class MPFBatchController extends MPFController {

    /**
     * Constructor for MPFBatchController. Simply initializes super class.
     *
     * @param pipeline Pipeline for the app
     * @param config   kafka configuration
     */
    public MPFBatchController(TLMessagePipeline pipeline, MPFKafkaConfig config) {
        super(pipeline, config);
    }

    @Override
    protected Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(MPFPayloadBase message,
                                                                                MessageHolder messageHolder) {
        return super.getMessageProcessors(message, messageHolder)
                .doOnSuccess(processorMap -> messageHolder.setHandlers(processorMap.keySet()));
    }

    @Override
    protected Completable setMessageStateInMemcached(MessageHolder messageHolder) {
        // Wait to set message state until preCommitHook is called.
        return Completable.complete();
    }

    @Override
    public void trimMessageHolder(MessageHolder messageHolder) {
        // No-op. Adapter needed to set message state after pre commit hook executes
    }

    @Override
    public Single<Boolean> shouldMessageBeSkipped(MessageAdapter adapter) {
        return adapter.shouldMessageBeSkipped(true);
    }

    /**
     * Get the list of Kafka message wrappers to publish to Kafka now.
     * Coupled request messages will instead be added to the MessageHolder to publish later.
     *
     * @param holder                   Message holder
     * @param s3MessageKeyToMessageMap Map of s3MessageKey to outgoing message
     * @return Single list of wrapped Kafka messages to publish
     */
    @Override
    protected Single<List<KafkaOutboundMessageWrapper>> getKafkaMessagesToPublish(
            MessageHolder holder, Map<String, MPFPayloadBase> s3MessageKeyToMessageMap) {
        Map<String, MPFPayloadBase> nonCoupledRequestMessages = new ConcurrentHashMap<>();
        Map<String, MPFPayloadBase> coupledRequestMessages = new ConcurrentHashMap<>();
        s3MessageKeyToMessageMap.forEach((key, value) -> {
            if (isCoupledRequestMessage(holder, (Message) value)) {
                coupledRequestMessages.put(key, value);
            } else {
                nonCoupledRequestMessages.put(key, value);
            }
        });

        Single<List<KafkaOutboundMessageWrapper>> coupledKafkaMessagesSingle =
                super.getKafkaMessagesToPublish(holder, coupledRequestMessages);
        Single<List<KafkaOutboundMessageWrapper>> nonCoupledKafkaMessagesSingle =
                super.getKafkaMessagesToPublish(holder, nonCoupledRequestMessages);

        return Single.zip(coupledKafkaMessagesSingle, nonCoupledKafkaMessagesSingle,
                (coupledKafkaMessages, nonCoupledMessages) -> {
                    holder.setOutgoingMessages(coupledKafkaMessages);
                    return nonCoupledMessages;
                });
    }

    /**
     * Determine whether the given outgoing message is a coupled request message.
     *
     * @param holder  Message holder holding the incoming message adapter
     * @param message Outgoing message to check
     * @return True if the outgoing message is a coupled request message and will be expected to send a response.
     */
    private boolean isCoupledRequestMessage(MessageHolder holder, Message message) {
        return (message.getMessageClass().isRequest
                && CollectionUtils.isNotEmpty(message.getStack())
                && !MPFErrorHandlingUtil.isErrorMessageType(holder.getMessageAdapter().getMessageType(), appName))
                || isCoupledTimerRequestMessage(message);
    }

    /**
     * Determine whether the given message is a timer for a coupled request message.
     * Message service will indicate that it's a request or response,
     * message processing started time will indicate that it is not a retry timer (and therefore not a response),
     * and a non-empty stack will indicate that the request is coupled.
     *
     * @param message Message to check
     * @return True if given message is a submit timer message for a coupled request message that will send a response.
     */
    private boolean isCoupledTimerRequestMessage(Message message) {
        if (message.getMessageType().startsWith(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE)) {
            Try<MessageServiceManagerTimerMessagePayloadV5> timerPayload = Json.decodeValueRelaxed(message.getPayload(),
                    MessageServiceManagerTimerMessagePayloadV5.class);
            return timerPayload.map(payload -> {
                List<MessageStackEntry> stack = MessageTimerUtils.decodeMessageStack(payload);
                AtomicReference<String> messageService = new AtomicReference<>();
                AtomicReference<Long> messageProcessingStartedTime = new AtomicReference<>();
                if (Objects.nonNull(payload.getData().getJsonBlob())) {
                    Json.decodeValueRelaxed(payload.getData().getJsonBlob(), TimerJsonData.class)
                            .onSuccess(jsonData -> {
                                messageService.set(jsonData.getMessageService());
                                messageProcessingStartedTime.set(jsonData.getMessageProcessingStartedTime());
                            });
                } else {
                    messageService.set(payload.getData().getMessageService());
                    messageProcessingStartedTime.set(payload.getData().getMessageProcessingStartedTime());
                }
                return StringUtils.isNotBlank(messageService.get())
                        && Objects.nonNull(messageProcessingStartedTime.get())
                        && CollectionUtils.isNotEmpty(stack);
            }).orElse(false);
        }
        return false;
    }
}
