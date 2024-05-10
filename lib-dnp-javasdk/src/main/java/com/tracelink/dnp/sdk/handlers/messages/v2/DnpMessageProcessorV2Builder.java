/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpActivityProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderErrorMessageMessageProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpNotificationProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TLTransactionWorkflowRuntimeHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpActivityProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderErrorMessageProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpTransactionWorkflowProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpNotificationProcessorRxV2;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

/**
 * The builder class to create different types of V2 message handler processors
 * Created by itopping 17Dec2021
 */

public class DnpMessageProcessorV2Builder extends DnpMessageProcessorBuilderBase {
    private TLMessageHandlerRxV2 messageHandlerRx;

    /**
     * Pass TLDeciderMessageHandlerRx to reactive decider processor
     *
     * @param deciderMessageHandlerRx - reactive decider message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLDeciderMessageHandlerRxV2 deciderMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        messageHandlerRx = deciderMessageHandlerRx;
        messageHandlerType = MessageHandlerType.DECIDER_RX;
        return this;
    }

    /**
     * Pass TLActivityMessageHandlerRx to reactive activity processor
     *
     * @param activityMessageHandlerRx - reactive activity message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLActivityMessageHandlerRxV2 activityMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        messageHandlerRx = activityMessageHandlerRx;
        messageHandlerType = MessageHandlerType.ACTIVITY_RX;
        return this;
    }

    /**
     * Pass TLNotificationMessageHandlerRx to reactive notification processor
     *
     * @param notificationMessageHandlerRx - reactive notification message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(
            TLNotificationMessageHandlerRxV2 notificationMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        messageHandlerRx = notificationMessageHandlerRx;
        messageHandlerType = MessageHandlerType.NOTIFICATION_RX;
        return this;
    }

    /**
     * Pass TLErrorMessageHandlerRxV2 to reactive error processor
     *
     * @param errorMessageHandlerRxV2 - reactive error message handler
     * @return DnpMessageProcessorV2Builder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLErrorMessageHandlerRxV2 errorMessageHandlerRxV2) {
        preflightCheckMessageHandlerNotAssigned();
        messageHandlerRx = errorMessageHandlerRxV2;
        messageHandlerType = MessageHandlerType.ERROR_RX;
        return this;
    }

    /**
     * Pass TLTransactionWorkflowHandlerRx to reactive message processor
     *
     * @param transactionWorkflowHandlerRx - reactive message handler
     * @return DnpMessageProcessorV2Builder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(
            TLTransactionWorkflowRuntimeHandlerRx transactionWorkflowHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        messageHandlerRx = transactionWorkflowHandlerRx;
        messageHandlerType = MessageHandlerType.TRANSACTION_WORKFLOW_RX;
        return this;
    }

    /**
     * The method to check which type of message handler that scanned,
     * use the type of the message handler to create corresponding message handler processor
     *
     * @param messageHandler - message handler class
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(Object messageHandler) {
        if (messageHandler instanceof TLTransactionWorkflowRuntimeHandlerRx) {
            return withMessageHandler((TLTransactionWorkflowRuntimeHandlerRx) messageHandler);
        } else if (messageHandler instanceof TLDeciderMessageHandlerRxV2) {
            return withMessageHandler((TLDeciderMessageHandlerRxV2) messageHandler);
        } else if (messageHandler instanceof TLActivityMessageHandlerRxV2) {
            return withMessageHandler((TLActivityMessageHandlerRxV2) messageHandler);
        } else if (messageHandler instanceof TLNotificationMessageHandlerRxV2) {
            return withMessageHandler((TLNotificationMessageHandlerRxV2) messageHandler);
        } else if (messageHandler instanceof TLErrorMessageHandlerRxV2) {
            return withMessageHandler((TLErrorMessageHandlerRxV2) messageHandler);
        } else {
            throw new IllegalArgumentException("Invalid message handler type.");
        }
    }

    public TLMessageHandlerRxV2 getMessageHandlerRx() {
        return messageHandlerRx;
    }

    /**
     * Build reactive message processor
     *
     * @return Try of TLMessageProcessor
     */
    private Try<TLMessageProcessor> buildProcessorRx() {
        return Try.of(this::getTLMessageProcessorRx);
    }

    /**
     * Method to create different types of reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorRx() {
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_RX:
                messageProcessor = new DnpDeciderProcessorRxV2(this);
                break;
            case ACTIVITY_RX:
                messageProcessor = new DnpActivityProcessorRxV2(this);
                break;
            case NOTIFICATION_RX:
                messageProcessor = new DnpNotificationProcessorRxV2(this);
                break;
            case ERROR_RX:
                messageProcessor = new DnpDeciderErrorMessageProcessorRxV2(this);
                break;
            case TRANSACTION_WORKFLOW_RX:
                messageProcessor = new DnpTransactionWorkflowProcessorRx(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
    }

    /**
     * Build Javascript message processor
     *
     * @return Try of TLMessageProcessor
     */
    private Try<TLMessageProcessor> buildProcessorJs() {
        return Try.of(this::getTLMessageProcessorJs);
    }

    /**
     * Method to create different types of Javascript message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorJs() {
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_JS:
                messageProcessor = new DnpDeciderProcessorJsV2(this);
                break;
            case ACTIVITY_JS:
                messageProcessor = new DnpActivityProcessorJsV2(this);
                break;
            case NOTIFICATION_JS:
                messageProcessor = new DnpNotificationProcessorJsV2(this);
                break;
            case ERROR_JS:
                messageProcessor = new DnpDeciderErrorMessageMessageProcessorJsV2(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
    }

    /**
     * Build reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildRx() {
        return preflightCheck()
                .flatMap(x -> buildProcessorRx())
                .toSingle();
    }

    /**
     * Build Javascript message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildJs() {
        return preflightCheck()
                .flatMap(x -> preflightCheckJsComponents())
                .flatMap(x -> buildProcessorJs())
                .toSingle();
    }
}
