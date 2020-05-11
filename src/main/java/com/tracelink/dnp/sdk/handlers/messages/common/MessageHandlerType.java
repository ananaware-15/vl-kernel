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
 *
 * @author: Andy Nie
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
     * Represents for TLActivityMessageHandler
     */
    ACTIVITY,
    /**
     * Represents for TLActivityMessageHandlerRx
     */
    ACTIVITY_RX,
    /**
     * TLNotificationMessageHandler
     */
    NOTIFICATION,
    /**
     * TLNotificationMessageHandlerRx
     */
    NOTIFICATION_RX
}
