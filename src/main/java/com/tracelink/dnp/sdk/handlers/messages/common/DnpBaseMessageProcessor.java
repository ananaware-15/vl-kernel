package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.utils.functional.Try;

abstract class DnpBaseMessageProcessor implements TLMessageProcessor {
    protected String messageService;
    protected String messageType;

    protected final void initMessageServiceAndType() {
        getAnnotationInformation()
                .onSuccess(annotations -> {
                    this.messageService = annotations.messageService();
                    this.messageType = annotations.messageType();
                })
                .orElseThrow(err -> {
                    String errMsg = String.format("Fail to get message handler annotation for %s",
                            this.getClass().getSimpleName());
                    throw new IllegalArgumentException(errMsg, err);
                });
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();
}
