package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;

import java.util.Optional;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;


abstract class DnpBaseMessageProcessor implements TLMessageProcessor {

    protected final ModuleContext moduleContext;
    protected String messageService;
    protected String messageType;

    DnpBaseMessageProcessor(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
    }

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

    /**
     * Convert the payload of an incoming MPF message to a GenericTLObject.
     * Avoids problems with explicitly casting the payload as a Java object in JS modules.
     *
     * @param mpfIntermidateMessage Incoming intermediate message with payload
     * @return MPFIntermidateMessage with payload in form of GenericTLObject
     */
    protected Single<MPFIntermidateMessage> makePayloadForJsHandler(MPFIntermidateMessage mpfIntermidateMessage) {
        GenericTLObject payloadObject = new GenericTLObject()
                .with(PAYLOAD_KEY, mpfIntermidateMessage.getMessageInternal().getPayload());
        mpfIntermidateMessage.setPayload(payloadObject);
        return Single.just(mpfIntermidateMessage);
    }

    /**
     * Allows message handlers to have their source updated at runtime.
     *
     * @param fileMonitor        File monitor
     * @param sourceCodeLocation Path to source
     * @param reloadFileMethod   Function to reload file in source
     */
    protected void setFileMonitorSource(FileMonitor fileMonitor, String sourceCodeLocation,
                                        FileMonitor.UpdateNotificationCallback reloadFileMethod) {
        Optional.ofNullable(fileMonitor)
                .ifPresent(fm -> fm.notifyOnUpdate(sourceCodeLocation, reloadFileMethod));
    }

    protected Single<MPFIntermidateMessage> pushMessageToCallStack(MPFIntermidateMessage imMessage) {
        return imMessage.getContext()
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Failed to get DnpContextRx")))
                .map(TLContext::log)
                .map(logger -> {
                    String messageService =
                            getAnnotationInformation().map(TLMessageHandler::messageService).orElse(StringUtils.EMPTY);

                    MPFHeaderInternal headerInternal = new MPFHeaderInternal();
                    headerInternal.setInputMessageType(
                            imMessage.getMessageInternal().getMpfHeaderInternal().getInputMessageType());
                    headerInternal.setDestinationMessageService(messageService);

                    CallStackUtils.pushMessageToCallStack(moduleContext, logger,
                            imMessage.getMessageInternal(), headerInternal);
                    return imMessage;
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
