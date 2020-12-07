package com.tracelink.dnp.sdk.handlers.messages.js;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackImpl;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;

class MessageHandlerJs<T> extends JsEntity {
    private final String name;
    private final Function<String, GraalContextPool> poolSupplier;
    private GraalContextPool graalContextPool;
    private final TLMessageHandler annotationInformation;

    static {
        registerTLObjectDeserializer();
//        registerTlDeciderMessageDeserializer();
        registerTlMPFContextSerializer();
    }

    public MessageHandlerJs(ModuleContext moduleContext,
                            MessageHandler handlerInfo,
                            Function<String, GraalContextPool> poolSupplier) {
        super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()));
        this.poolSupplier = poolSupplier;
        this.name = createName(handlerInfo);
        this.graalContextPool = poolSupplier.apply(createName(handlerInfo));
        this.annotationInformation = handlerInfo.toTlMessageHandler();
        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);
    }

    private static String createName(MessageHandler handlerInfo) {
        String[] parts = handlerInfo.getHandler().split("/");
        return parts[parts.length - 1].replace(".js", "");
    }

    private void onConfigChange(Map<String, Object> configMap) {
        graalContextPool = poolSupplier.apply(name);
    }

    public Try<TLMessageHandler> getAnnotationInformation() {
        return Try.success(this.annotationInformation);
    }

    public Single<T> processMessage(DnpContextJs dnpContextJs,
                                    MPFContext mpfContext,
                                    TLObject tlObject,
                                    Class<? extends T> successReturnClass,
                                    Class<? extends T> errorReturnClass) {
        return asyncExecute(graalContextPool,
                dnpContextJs,
                "handleMessage",
                dnpContextJs,
                JsUtils.wrapObjectForJavaScript(mpfContext),
                JsUtils.wrapObjectForJavaScript(((String) ((GenericTLObject) tlObject).get(PAYLOAD_KEY))))
                .flatMap(json -> this.toMessageReturn(json, successReturnClass, errorReturnClass))
                .onErrorResumeNext(err -> Single.error(new MessageProcessException(err.getMessage(), err)));
    }

    private Single<T> toMessageReturn(String json,
                                      Class<? extends T> successReturnClass,
                                      Class<? extends T> errorReturnClass) {
        if (StringUtils.isEmpty(json)) {
            return null;
        }

        Try<T> successTry = Json.IMPL.decodeValue(json, successReturnClass).map(res -> (T) res);

        if (successTry.isSuccess()) {
            return successTry.toSingle();
        } else {
            Try<T> errorTry = Json.IMPL.decodeValue(json, errorReturnClass).map(res -> (T) res);
            return errorTry.toSingle();
        }
    }

    /**
     * Registers a specialized Deserializer for TLObject class because it is an interface and by default
     * the mapper fails to deserialize the TLObject class.
     */
    private static void registerTLObjectDeserializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(TLObject.class, new TLObjectDeserializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TLObjectDeserializer extends StdDeserializer<TLObject> {

        protected TLObjectDeserializer() {
            super(TLObject.class);
        }

        @Override
        public TLObject deserialize(JsonParser parser, DeserializationContext ctxt) throws IOException {
            JsonNode node = parser.readValueAsTree();
            return Objects.isNull(node)
                   ? new GenericTLObject()
                   : Json.convertValue(node, GenericTLObject.class).orElseThrow(IOException::new);
        }
    }

    /**
     * Registers a specialized Deserializer for TLDeciderMessage class because it is an abstract class and by default
     * the mapper fails to deserialize the TLDeciderMessage class.
     */
    private static void registerTlDeciderMessageDeserializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(TLDeciderMessage.class, new TLDeciderMessageDeserializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TLDeciderMessageDeserializer extends StdDeserializer<TLDeciderMessage> {

        public TLDeciderMessageDeserializer() {
            super(TLDeciderMessage.class);
        }

        @Override
        public TLDeciderMessage deserialize(JsonParser parser, DeserializationContext ctxt) throws IOException {
            JsonNode node = parser.readValueAsTree();
            return Json.convertValue(node, TLStartProcessingMessage.class).orElseThrow(IOException::new);
        }
    }

    /**
     * Registers a specialized Serializer for MPFContext class because it is an interface and contains fields
     * defined as interfaces.
     * By default the mapper fails to serialize the MPFContext.
     */
    private static void registerTlMPFContextSerializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addSerializer(MPFContext.class, new TlMPFContextSerializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TlMPFContextSerializer extends StdSerializer<MPFContext> {

        protected TlMPFContextSerializer() {
            super(MPFContext.class);
        }

        @Override
        public void serialize(MPFContext value, JsonGenerator gen, SerializerProvider provider) throws IOException {
            if (Objects.nonNull(value)) {
                gen.writeStartObject();
                gen.writeStringField("messageProcessingId", value.messageProcessingId());
                gen.writeStringField("inputMessageType", value.inputMessageType());
                if (Objects.nonNull(value.mpfHistory())) {
                    MPFHistoryImpl mpfHistoryImpl = MPFHistoryImpl.builder()
                            .withHistory(value.mpfHistory().history())
                            .build();
                    gen.writeObjectField("mpfHistory", mpfHistoryImpl);
                }
                if (Objects.nonNull(value.mpfStack())) {
                    List<MPFStackEntry> mpfStackEntries = Lists.newArrayList();
                    while (!value.mpfStack().isEmpty()) {
                        MPFStackEntry mpfStackEntry = value.mpfStack().pop();
                        mpfStackEntries.add(MPFStackEntryImpl.builder()
                                .withInputMessageType(mpfStackEntry.inputMessgeType())
                                .withMessageClass(mpfStackEntry.messageClass())
                                .withSequenceNumber(mpfStackEntry.sequenceNumber())
                                .withReturnMessageService(mpfStackEntry.returnMessageService())
                                .build());
                    }

                    MPFStackImpl mpfStackImpl = MPFStackImpl.builder()
                            .withStack(mpfStackEntries)
                            .build();
                    gen.writeObjectField("mpfStack", mpfStackImpl);
                }
                gen.writeEndObject();
            }
        }
    }
}
