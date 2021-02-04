package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;

import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Triple;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;

import java.util.Optional;
import java.util.concurrent.ExecutorService;


abstract class DnpBaseMessageProcessor implements TLMessageProcessor {
    protected String messageService;
    protected String messageType;

    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    DnpBaseMessageProcessor(DnpMessageProcessorBuilder builder) {
        this.vertx = builder.getVertx();
        this.threadPool = builder.getThreadPool();
        this.moduleConfig = builder.getConfig();
        this.moduleContext = builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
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
       /* String appName = Optional.ofNullable(mpfIntermidateMessage.getContext().blockingGet().headers().message())
                .map(MessageHeaders::appName).orElse("??");
        JsonSchemaManager.getInstance(moduleContext).validateJson(vertx, appName,
                mpfIntermidateMessage.getMessageInternal().getPayload(), "topicName", this.defaultLogger); */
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

    private ContextLogger createStartupLogger(String licensePlate) {
        return Utils.createLogger("default", "startup", "prometheus",
            this.getClass(), licensePlate, moduleContext);
    }
}
