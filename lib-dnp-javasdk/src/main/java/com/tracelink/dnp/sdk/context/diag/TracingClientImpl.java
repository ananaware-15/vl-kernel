package com.tracelink.dnp.sdk.context.diag;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.diag.TLTraceOperation;
import com.tracelink.dnp.api.context.diag.TracingClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsError;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

@JsClass(displayName = "TracingClient", description = "Provides access to the tracing client")
public class TracingClientImpl implements TracingClient {

    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;
    private final ContextLogger logger;
    private final ModuleContext moduleContext;
    private final HeadersInternalRequestHeaderV2 header;

    public TracingClientImpl(DnpContextBuilder builder) {
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(builder.getVertx(), builder.getLogger());
        this.logger = builder.getLogger();
        this.moduleContext = builder.getModuleContext();
        this.header = builder.getHeader();
    }

    @JsFunction(description = "Initiate a new span for a specific operation",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "operationName",
                            description = "Operation name")
            },
            returnType = @JsReturnType(type = TLTraceOperationJs.class, description = "Trace operation"))
    @PolyglotHostAccess
    @Override
    public TLTraceOperation initiateSpan(String operationName) throws InternalServerErrorException {
        return initiateSpan(operationName, (Map<String, String>) null);
    }

    /**
     * Initiate a new span for a specific operation.
     *
     * @param operationName Name of the operation being traced
     * @param tags          Additional tags to be associated with the span
     * @throws InternalServerErrorException If an error is returned from OpenTelemetry
     * @return A new trace operation
     */
    @Override
    public TLTraceOperation initiateSpan(String operationName, Map<String, String> tags)
            throws InternalServerErrorException {
        var operationInfo = createOperationInformation(operationName, tags);
        return openTelemetryClient.initiateInternalSpan(operationInfo, TracingPolicy.ALWAYS)
                .orElseThrow(ex -> new InternalServerErrorException("Failed to initiate span", ex));
    }

    @JsFunction(description = "Initiate a new span for a specific operation",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "operationName",
                            description = "Operation name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Tags for the span")
            },
            returnType = @JsReturnType(type = TLTraceOperationJs.class, description = "Trace operation"))
    @PolyglotHostAccess
    public TLTraceOperation initiateSpan(String operationName, TLJsonObject tags) throws InternalServerErrorException {
        if (tags == null) {
            return initiateSpan(operationName, (Map<String, String>) null);
        }
        Map<String, String> tagsMap = tags.getMap().entrySet().stream()
                .filter(TracingClientImpl::isValidEntry)
                .map(entry -> Pair.of(entry.getKey(), entry.getValue().toString()))
                .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
        return initiateSpan(operationName, tagsMap);
    }

    @JsFunction(description = "End the span for a specific operation",
            parameters = {
                    @JsParameter(type = TLTraceOperationJs.class,
                            name = "traceOperation",
                            description = "Trace operation")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @PolyglotHostAccess
    public void endSpan(TLTraceOperation traceOperation) throws InternalServerErrorException {
        endSpan(traceOperation, null);
    }

    @JsFunction(description = "End the span for a specific operation",
            parameters = {
                    @JsParameter(type = TLTraceOperationJs.class,
                            name = "traceOperation",
                            description = "Trace operation"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The error that caused the span to fail")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @PolyglotHostAccess
    public void endSpan(TLTraceOperation traceOperation, Throwable throwable) throws InternalServerErrorException {
        TLOperation tlOperation = (TLOperation) traceOperation;
        openTelemetryClient.endInternalSpan(tlOperation, new InternalOperationInformation(), throwable)
                .orElseThrow(ex -> new InternalServerErrorException("Failed to end span", ex));
    }

    private static boolean isValidEntry(Map.Entry<String, Object> entry) {
        return StringUtils.isNotBlank(entry.getKey()) && Objects.nonNull(entry.getValue());
    }

    private InternalOperationInformation createOperationInformation(String operationName, Map<String, String> tags) {
        return new InternalOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.INTERNAL)
                .withOperationIdentifier(operationName)
                .withCustomAttributes(tags)
                .withApplicationId(moduleContext.getApplicationId())
                .withApplicationName(moduleContext.getApplicationName())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withModuleName(moduleContext.getModuleName())
                .withContextualOwnerId(header.getContextualOwner())
                .withLicensePlate(header.getLicensePlate())
                .withOwnerId(header.getContext().getOwnerId());
    }

    @JsClass(displayName = "TLTraceOperation", description = "Trace operation")
    private static class TLTraceOperationJs implements TLTraceOperation {
        private TLOperation delegate;

        public void setDelegate(TLOperation delegate) {
            this.delegate = delegate;
        }

        public TLOperation getDelegate() {
            return delegate;
        }
    }
}
