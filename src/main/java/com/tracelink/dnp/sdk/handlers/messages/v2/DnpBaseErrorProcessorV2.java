/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.parser.Json;

import org.apache.commons.lang3.StringUtils;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The class for DnpBaseErrorProcessorRxV2 for base processing of decider error messages.
 * Created by astucki 29MAR2022
 */
public abstract class DnpBaseErrorProcessorV2 extends DnpBaseDeciderProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE = "error";
    private static final DnpContextBuilder.BuilderType BUILDER_TYPE = DnpContextBuilder.BuilderType.RX;

    protected DnpBaseErrorProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().addErrorHandler(this));
    }

    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().removeErrorHandler(this));
    }

    protected abstract <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 intermediateMessage, T payload);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        return Single.just(messageV2)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> {
                    Timer.Sample sample = Timer.start();
                    return decodeAndValidatePayload(message)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(intMessage -> handleMessage(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(deciderMessageReturn -> {
                    Timer.Sample sample = Timer.start();
                    return handleErrorDeciderReturn(messageV2, deciderMessageReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                });
    }

    /**
     * Handle the return from a decider error processor.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param deciderReturn Decider return object
     * @return Single list of messages to publish
     */
    private Single<List<MPFPayloadBase>> handleErrorDeciderReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                  TLDeciderReturnV2 deciderReturn) {
        List<MessageStackEntry> stack = mpfIntermediateMessage.getMessage().getStack();
        String finalMessageProcessingId = mpfIntermediateMessage.getMessage().getMessageProcessingId();
        long finalMessageProcessingStartedTime = mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime();
        Single<List<Message>> factList = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(deciderReturn.getFactList())
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> NotificationMessageUtils.validateFact(
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload())
                                .flatMap(ign -> NotificationMessageUtils.createFactMessage(
                                        this.defaultLogger,
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload(),
                                        mpfIntermediateMessage.getUpdatedHeader(),
                                        disableTranslate ? Optional.empty() : Optional.of(translateClient)
                                ))).toList());

        Single<Optional<Message>> requestMessage = validateRequestList(deciderReturn.getRequestList())
                .flatMap(ign -> shouldDeciderResponseBeSent(deciderReturn)
                        ? getTranslateClient(mpfIntermediateMessage)
                        .flatMap(translateClient -> Single.just(deciderReturn.getRequestList().get(0))
                                //TODO TLNK-35975 Update for Scatter/Gather
                                .flatMap(tlRequestMessage -> {
                                    String messageService = deciderReturn.getActionType()
                                            == TLDeciderReturnV2.ActionType.SEND_REQUEST
                                            ? tlRequestMessage.getMessageService() : MessageUtils
                                            .getMessageServiceFromStack(mpfIntermediateMessage.getMessage());
                                    return validateRequestListMessage(
                                            deciderReturn, tlRequestMessage, messageService)
                                            .andThen(Single.defer(() ->
                                                    createDeciderErrorResponseMessage(mpfIntermediateMessage,
                                                            tlRequestMessage, messageService, finalMessageProcessingId,
                                                            finalMessageProcessingStartedTime,
                                                            deciderReturn, translateClient)));
                                })
                        )
                        .map(Optional::of)
                        : Single.just(Optional.empty()));

        return requestMessage.zipWith(factList, (requestOptional, facts) -> {
            List<MPFPayloadBase> messageList = new ArrayList<>(facts);
            requestOptional.ifPresent(messageList::add);
            return messageList;
        });
    }

//    /**
//     * Updates headers for an incoming message.
//     *
//     * @param imMessage Incoming message to update
//     * @return Single of IntermediateMessage with updated headers
//     */
//    Single<MPFIntermediateMessageV2> updateHeadersForTimer(MPFIntermediateMessageV2 imMessage,
//                                                   TLDeciderReturnV2 deciderReturnV2) {
//        HeadersInternalRequestHeaderV2 header = imMessage.getMessage().getContext().getHeaders();
//        HeaderContextV2 context = imMessage.getMessage().getContext().getHeaders().getContext();
//
//        return MPFErrorHandlingUtil
//                .validateSubmitMessageTimerRequest(messageType, timerName, payload, msUntilExecute, messageService)
//                .andThen(MessageTimerUtils.generateMPFHeaderForFact(
//                MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE))
//                .map(mpfHeaderInternal -> {
//                    MessageInternal messageInternal = new MessageInternal();
//                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
//                    messageInternal.setDnpMessageHeaderInternal(MessageUtils.createDNPMessageHeader(header));
//                    messageInternal.setPayload(
//                            Json.encode(new MessageServiceManagerTimerMessagePayloadV1()
//                                    .withData(new Data()
//                                            .withTimerName(timerName)
//                                            .withMessageType(messageType)
//                                            .withPayload(Json.encode(payload).get())
//                                            .withRunAtTime(System.currentTimeMillis() + msUntilExecute)
//                                            .withIsRecurring(timerRecurInterval > 0)
//                                            .withTimerRecurringInterval(timerRecurInterval)
//                                            .withAuthZToken(header.getContext().getAuthzToken())
//                                            .withLicensePlate(header.getLicensePlate())
//                                            .withLocalizationCode(header.getLocalizationCode())
//                                            .withProcessNetworkIdentifier(header.getProcessNetworkId())
//                                            .withContextualOwner(header.getContextualOwner())
//                                            .withOwnerIdentifier(header.getContext().getOwnerId())
//                                            .withStack(Json.encode(header.getStack()).orElse(""))
//                                    )
//                            ).orElseThrow(IllegalArgumentException::new));
//                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
//                    return messageInternal;
//                });
//
//        return Single.just(imMessage.withUpdatedHeader(new HeadersInternalRequestHeaderV2()
//                .withEventName(String.format("%s:%s", messageService, messageType))
//                .withCorrelationId(StringUtils.EMPTY)
//                .withLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate())
//                .withLocalizationCode(header.getLocalizationCode())
//                .withDataspace(header.getDataspace())
//                .withFromMethod(StringUtils.EMPTY)
//                .withStack(header.getStack())
//                .withSpanId(header.getSpanId())
//                .withTraceId(header.getTraceId())
//                .withContextualOwner(header.getContextualOwner())
//                .withProcessNetworkId(header.getProcessNetworkId())
//                .withPartnerNetworkNodeId(header.getPartnerNetworkNodeId())
//                .withBusinessObjectTypeId(header.getBusinessObjectTypeId())
//                .withContext(new HeaderContextV2()
//                        .withAuthzToken(context.getAuthzToken())
//                        .withEventId(uuid())
//                        .withOwnerId(context.getOwnerId())
//                        .withAppName(moduleContext.getAppName())
//                        .withPublisher(uuid())
//                        .withTimestamp(utcNow()))
//                .withIsMock(false)
//                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, messageType)));
//    }

//    Single<TLDeciderReturnV2> createRetryTimer(TLDeciderReturnV2 deciderReturnV2) {
//        if (deciderReturnV2.getPauseDuration() > 0) {
//            long timerId = vertx.setTimer(deciderReturnV2.getPauseDuration() * 1000, id -> {
//                Timer.Sample sample = Timer.start();
//                defaultLogger.info("Sending message with timer ID: {}", id);
//                producer.send(producerRecord);
//                sample.stop(kafkaMetricTimer);
//            });
//            defaultLogger.info("Delaying message send for {} seconds with timer ID: {}",
//                    deciderReturnV2.getPauseDuration(), timerId);
//
//        }
//        return Single.just(deciderReturnV2);
//    }

    /**
     * Creates message that will be republished to kafka. If the message is a request, delay can be added for backoff.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param tlRequestMessage Request message to send
     * @param messageService Message service to send to
     * @param messageProcessingId Message processing ID
     * @param messageProcessingStartedTime Start time of message processing
     * @param deciderReturn Decider return object
     * @param translateClient Translate client
     * @return Single of Message
     */
    private Single<Message> createDeciderErrorResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                              TLRequestMessageV2 tlRequestMessage,
                                                              String messageService,
                                                              String messageProcessingId,
                                                              long messageProcessingStartedTime,
                                                              TLDeciderReturnV2 deciderReturn,
                                                              TranslateClient translateClient) {
        Single<Message> deciderResponseMessage;
        Message processedMessage = mpfIntermediateMessage.getMessage();
        List<MessageStackEntry> stack = processedMessage.getStack();
        if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.SEND_REQUEST) {
            deciderResponseMessage = RequestMessageUtils.createErrorDeciderRequestMessage(defaultLogger,
                    tlRequestMessage.getMessageType(),
                    tlRequestMessage.getMessageService(),
                    tlRequestMessage.getPayload(),
                    mpfIntermediateMessage,
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack, deciderReturn.getPauseDuration());
        } else {
            deciderResponseMessage = RequestMessageUtils.createResponseMessage(this.defaultLogger,
                    tlRequestMessage.getMessageType(),
                    messageService,
                    tlRequestMessage.getPayload(),
                    messageProcessingId,
                    messageProcessingStartedTime,
                    mpfIntermediateMessage.getUpdatedHeader(),
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack);
        }
        return deciderResponseMessage;
    }

    /**
     * Get FQN for error message handlers
     *
     * @return FQN(fullyQualifiedName)
     */
    @Override
    public String getFQN() {
        return disableRouting() ? messageService : getPrefix() + messageService;
    }

    @Override
    public String getName() {
        return messageService;
    }
}
