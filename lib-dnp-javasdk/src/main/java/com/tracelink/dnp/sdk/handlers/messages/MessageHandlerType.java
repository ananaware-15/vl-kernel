/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

/**
 * enum for the different message handler types
 */
public enum MessageHandlerType {
    /**
     * Represents for TLDeciderMessageHandler
     */
    DECIDER_NONRX,
    /**
     * Represents for TLDeciderMessageHandlerRx
     */
    DECIDER_RX,
    /**
     * Represents for TLDeciderMessageHandlerJs
     */
    DECIDER_JS,
    /**
     * Represents for TLActivityMessageHandler
     */
    ACTIVITY_NONRX,
    /**
     * Represents for TLActivityMessageHandlerRx
     */
    ACTIVITY_RX,
    /**
     * Represents for TLActivityMessageHandlerJs
     */
    ACTIVITY_JS,
    /**
     * TLNotificationMessageHandler
     */
    NOTIFICATION_NONRX,
    /**
     * TLNotificationMessageHandlerRx
     */
    NOTIFICATION_RX,
    /**
     * TLNotificationMessageHandlerJs
     */
    NOTIFICATION_JS,
    /**
     * TLErrorMessageHandlerRx
     */
    ERROR_RX,
    /**
     * TLErrorMessageHandlerJs
     */
    ERROR_JS,
    /**
     * TLMessageFlowRuntimeHandlerRx
     */
    MESSAGE_FLOW_RX;
}
