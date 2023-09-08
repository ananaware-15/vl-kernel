/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import org.apache.commons.lang3.StringUtils;

import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper.generateStaticS3KeyForV2Message;

/**
 * The util class for the s3 message key methods.
 */
public class MessageKeyUtils {

    /**
     * Gets s3 message key. If s3 message key is blank, one will be created based on the state of this Message.
     *
     * @param msg the message
     * @return the s3 message key
     */
    public static String determineS3MessageKey(Message msg) {
        return StringUtils.isBlank(msg.getS3MessageKey()) ? createS3MessageKeyForSelf(msg) : msg.getS3MessageKey();
    }

    /**
     * Gets s3 message key. If s3 message key is blank, one will be created based on the state of this MessageStackEntry
     *
     * @param msgStackEntry Message Stack Entry
     * @return the s3 message key
     */
    public static String determineS3MessageKey(MessageStackEntry msgStackEntry) {
        return StringUtils.isBlank(msgStackEntry.getS3MessageKey())
                ? generateStaticS3KeyForV2Message(msgStackEntry.getMessageProcessingId(), msgStackEntry.getOwnerId(),
                msgStackEntry.getMessageProcessingStartedTime(), msgStackEntry.getDataspace())
                : msgStackEntry.getS3MessageKey();
    }

    /**
     * Creates and returns the s3 message key where this message will be stored.
     *
     * @return The s3 key where this message will be stored based on current message values.
     */
    private static String createS3MessageKeyForSelf(Message msg) {
        return generateStaticS3KeyForV2Message(msg.getMessageProcessingId(),
                msg.getContext().getPublishingOwnerId(),
                msg.getMessageProcessingStartedTime(), msg.getContext().getHeaders().getDataspace());
    }

    /**
     * Creates and returns the s3 message key where this message will be stored.
     *
     * @param msg the message
     * @return The s3 key where this message will be stored based on current message values.
     */
    public static String createS3TransferMessageKeyForSelf(Message msg) {
        return MPFS3Helper.generateTransferS3KeyForV2Message(msg.getMessageProcessingId(),
                msg.getContext().getPublishingOwnerId(), msg.getMessageProcessingStartedTime(),
                msg.getContext().getHeaders().getDataspace());
    }

    /**
     * Populates the s3 message key where this message will be stored and returns this message object.
     *
     * @param msg the message
     * @return This message, with s3MessageKey populated.
     */
    public static Message populateS3MessageKeyForSelf(Message msg) {
        msg.setS3MessageKey(createS3MessageKeyForSelf(msg));
        return msg;
    }
}
