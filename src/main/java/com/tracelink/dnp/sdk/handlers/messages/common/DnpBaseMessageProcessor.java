package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Triple;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;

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

    protected static <T> Single<Triple<T, MPFContext, TLObject>> getHandlerArguments(
            MPFIntermidateMessage mpfIntermidateMessage, Class<T> dnpContextClass) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .switchIfEmpty(Maybe.error(new MPFInternalServerErrorException("Fail to get DnpContextJs")))
                .toSingle()
                .map(dnpContextClass::cast)
                .map(dnpContextJs -> Triple.of(dnpContextJs, mpfContext, mpfIntermidateMessage.getPayload()));
    }

    protected Single<MPFIntermidateMessage> makePayloadForJsHandler(MPFIntermidateMessage mpfIntermidateMessage) {
        GenericTLObject payloadObject = new GenericTLObject()
                .with(PAYLOAD_KEY, mpfIntermidateMessage.getMessageInternal().getPayload());
        mpfIntermidateMessage.setPayload(payloadObject);
        return Single.just(mpfIntermidateMessage);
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
