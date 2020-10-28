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
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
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

class MessageHandlerJs<T> extends JsEntity {
    private final String name;
    private final Function<String, GraalContextPool> poolSupplier;
    private GraalContextPool graalContextPool;

    static {
        registerTlDeciderMessageDeserializer();
        registerTlMPFContextSerializer();
        registerTlActivityMessageReturnSuccessDeserializer();
    }

    public MessageHandlerJs(ModuleContext moduleContext,
                            MessageHandler handlerInfo,
                            Function<String, GraalContextPool> poolSupplier) {
        super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()));
        this.poolSupplier = poolSupplier;
        this.name = createName(handlerInfo);
        this.graalContextPool = poolSupplier.apply(createName(handlerInfo));
        ModuleConfigMonitor.register(moduleContext.getModuleName(), this::onConfigChange);
    }

    private static String createName(MessageHandler handlerInfo) {
        String[] parts = handlerInfo.getHandler().split("/");
        return parts[parts.length - 1].replace(".js", "");
    }

    private void onConfigChange(Map<String, Object> configMap) {
        graalContextPool = poolSupplier.apply(name);
    }

    public Single<T> processMessage(DnpContextJs dnpContextJs,
                                    MPFContext mpfContext,
                                    TLObject tlObject,
                                    Class<? extends T> successReturnClass,
                                    Class<? extends T> errorReturnClass) {
        return asyncExecute(graalContextPool,
                dnpContextJs,
                "processMessage",
                dnpContextJs,
                JsUtils.wrapObjectForJavaScript(mpfContext),
                JsUtils.wrapObjectForJavaScript(tlObject))
                .flatMap(json -> this.toMessageReturn(json, successReturnClass, errorReturnClass));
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
        public TLDeciderMessage deserialize(JsonParser parser, DeserializationContext ctxt)
                throws IOException {
            TLDeciderMessage message = new TLStartProcessingMessage();
            JsonNode node = parser.readValueAsTree();
            if (Objects.nonNull(node)) {
                JsonNode messageServiceNode = node.get("messageService");
                if (Objects.nonNull(messageServiceNode)) {
                    message.setMessageService(messageServiceNode.asText());
                }

                JsonNode messageTypeNode = node.get("messageType");
                if (Objects.nonNull(messageTypeNode)) {
                    message.setMessageType(messageTypeNode.asText());
                }

                JsonNode payloadNode = node.get("payload");
                if (Objects.nonNull(payloadNode)) {
                    message.setPayload(Json.convertValue(payloadNode, GenericTLObject.class).get());
                }
            }
            return message;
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

    /**
     * Registers a specialized Deserializer for TlActivityMessageReturnSuccess class because one of the fields
     * is defined as a interface.
     * By default the mapper fails to deserialize the TlActivityMessageReturnSuccess.
     */
    private static void registerTlActivityMessageReturnSuccessDeserializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(TLActivityMessageReturnSuccess.class,
                new TlActivityMessageReturnSuccessDeserializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TlActivityMessageReturnSuccessDeserializer
            extends StdDeserializer<TLActivityMessageReturnSuccess> {

        protected TlActivityMessageReturnSuccessDeserializer() {
            super(TLActivityMessageReturnSuccess.class);
        }

        @Override
        public TLActivityMessageReturnSuccess deserialize(JsonParser parser, DeserializationContext ctxt)
                throws IOException {
            TLActivityMessageReturnSuccess message = new TLActivityMessageReturnSuccess();
            JsonNode node = parser.readValueAsTree();
            if (Objects.nonNull(node)) {
                JsonNode messageTypeNode = node.get("messageType");
                if (Objects.nonNull(messageTypeNode)) {
                    message.setMessageType(messageTypeNode.asText());
                }

                JsonNode payloadNode = node.get("responsePayload");
                if (Objects.nonNull(payloadNode)) {
                    message.setResponsePayload(Json.convertValue(payloadNode, GenericTLObject.class).get());
                }
            }
            return message;
        }
    }
}
