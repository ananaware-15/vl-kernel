/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

/**
 * enum for the different message handler types
 */
public enum MessageHandlerType {
    /**
     * Represents for TLDeciderMessageHandler
     */
    DECIDER,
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
    ACTIVITY,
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
    NOTIFICATION,
    /**
     * TLNotificationMessageHandlerRx
     */
    NOTIFICATION_RX,
    /**
     * TLNotificationMessageHandlerJs
     */
    NOTIFICATION_JS
}
