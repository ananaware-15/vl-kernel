/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */
package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import org.mockito.ArgumentMatcher;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

/**
 * Argument matcher to verify that a MessageStackEntry has a given versionId and/or message key
 * Created by jpowell on 2023JUL10
 */
public class MessageStackEntryArgumentMatcher implements ArgumentMatcher<MessageStackEntry> {
    private String versionId;
    private final String messageKey;
    private boolean useLegacyKey = false;

    public MessageStackEntryArgumentMatcher(String messageKey) {
        this.messageKey = messageKey;
    }

    public MessageStackEntryArgumentMatcher withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    public MessageStackEntryArgumentMatcher withUseLegacyKey(boolean useLegacyKey) {
        this.useLegacyKey = useLegacyKey;
        return this;
    }

    /**
     * Informs if this matcher accepts the given argument.
     * <p>
     * The method should <b>never</b> assert if the argument doesn't match. It
     * should only return false.
     * <p>
     * See the example in the top level javadoc for {@link ArgumentMatcher}
     *
     * @param argument the argument
     * @return true if this matcher accepts the given argument.
     */
    @Override
    public boolean matches(MessageStackEntry argument) {
        boolean isMatch = argument.determineS3MessageKey(useLegacyKey).equals(messageKey);
        if (StringUtils.isNotBlank(versionId)) {
            isMatch &= argument.getS3VersionId().equals(versionId);
        }
        return isMatch;
    }
}
