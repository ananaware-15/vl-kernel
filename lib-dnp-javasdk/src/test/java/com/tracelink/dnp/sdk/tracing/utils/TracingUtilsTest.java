package com.tracelink.dnp.sdk.tracing.utils;

import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import org.junit.Test;

import java.util.HashMap;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TracingUtilsTest {

    @Test
    public void testFormatLog() {
        assertThat(
                TracingUtils.formatLog("processMessage", "message-processor:process-message:v1", "Receiving request..."),
                is("TLOpenTelemetryVertxTracer: [processMessage] [message-processor:process-message:v1] Receiving request..."));
    }

    @Test
    public void testProcessTags_WithCustomAttributes() {
        var operationIdentifier = "Query Post Processing";
        var licensePlate = "123456-abc";
        var moduleName = "module-environment-manager";
        var appName = "environment-manager";
        var appId = uuid();
        var manifestId = uuid();
        var ownerId = uuid();
        var deploymentId = uuid();

        // Create tag extractor and operation info
        var tagExtractor = new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor();
        var operationInfo = new InternalOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.INTERNAL)
                .withOperationIdentifier(operationIdentifier)
                .withProcessingIdentifier(licensePlate)
                .withModuleName(moduleName)
                .withManifestId(manifestId)
                .withApplicationName(appName)
                .withApplicationId(appId)
                .withDeploymentId(deploymentId)
                .withOwnerId(ownerId)
                .withContextualOwnerId(ownerId)
                .withLicensePlate(licensePlate);

        // Insert a couple custom attributes
        var customAttributeKey1 = "fromId";
        var customAttributeValue1 = uuid();

        var customAttributeKey2 = "queryResultCount";
        var customAttributeValue2 = "200";

        var customAttributes = new HashMap<String, String>();
        customAttributes.put(customAttributeKey1, customAttributeValue1);
        customAttributes.put(customAttributeKey2, customAttributeValue2);

        operationInfo.withCustomAttributes(customAttributes);

        // Process tags
        var attributesAndProcessingId = TracingUtils.processTags(operationInfo, tagExtractor, true);

        // Assert that returned Attributes object is correctly formed, including custom attributes
        assertThat(attributesAndProcessingId, notNullValue());
        assertThat(attributesAndProcessingId.getRight(), is(licensePlate));

        var attributes = attributesAndProcessingId.getLeft();
        assertThat(attributes.get(stringKey("opus.spanOperationType")), is("INTERNAL"));
        assertThat(attributes.get(stringKey("opus.operationIdentifier")), is(operationIdentifier));
        assertThat(attributes.get(stringKey("opus.processingIdentifier")), is(licensePlate));
        assertThat(attributes.get(stringKey("opus.moduleName")), is(moduleName));
        assertThat(attributes.get(stringKey("opus.manifestId")), is(manifestId));
        assertThat(attributes.get(stringKey("opus.applicationName")), is(appName));
        assertThat(attributes.get(stringKey("opus.applicationId")), is(appId));
        assertThat(attributes.get(stringKey("opus.deploymentId")), is(deploymentId));
        assertThat(attributes.get(stringKey("opus.ownerId")), is(ownerId));
        assertThat(attributes.get(stringKey("opus.contextualOwnerId")), is(ownerId));
        assertThat(attributes.get(stringKey("opus.licensePlate")), is(licensePlate));
        assertThat(attributes.get(stringKey(customAttributeKey1)), is(customAttributeValue1));
        assertThat(attributes.get(stringKey(customAttributeKey2)), is(customAttributeValue2));
    }

    @Test
    public void testProcessTags_WithProcessMessageAttributes() {
        var operationIdentifier = "message-processor:process-message:v1";
        var licensePlate = "123456-abc";
        var moduleName = "module-message-processor";
        var appName = "message-processor";
        var appId = uuid();
        var manifestId = uuid();
        var ownerId = uuid();
        var deploymentId = uuid();
        var messageService = "inventory-service";
        var messageType = "inventory-created";
        var msgProcessingIdentifier = uuid();

        var tagExtractor = new TLOpenTelemetryClientVertxImpl.ProcessMessageOperationTagExtractor();
        var operationInfo = new TraceMessageOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MESSAGE)
                .withOperationIdentifier(operationIdentifier)
                .withModuleName(moduleName)
                .withManifestId(manifestId)
                .withApplicationName(appName)
                .withApplicationId(appId)
                .withDeploymentId(deploymentId)
                .withOwnerId(ownerId)
                .withContextualOwnerId(ownerId)
                .withLicensePlate(licensePlate)
                .withMessageService(messageService)
                .withMessageType(messageType)
                .withMsgProcessingIdentifier(msgProcessingIdentifier);

        var attributesAndProcessingId = TracingUtils.processTags(operationInfo, tagExtractor, true);

        assertThat(attributesAndProcessingId, notNullValue());
        assertThat(attributesAndProcessingId.getRight(), is(licensePlate));

        var attributes = attributesAndProcessingId.getLeft();
        assertThat(attributes.get(stringKey("opus.spanOperationType")), is("PROCESS_MESSAGE"));
        assertThat(attributes.get(stringKey("opus.operationIdentifier")), is(operationIdentifier));
        assertThat(attributes.get(stringKey("opus.processingIdentifier")), is(""));
        assertThat(attributes.get(stringKey("opus.moduleName")), is(moduleName));
        assertThat(attributes.get(stringKey("opus.manifestId")), is(manifestId));
        assertThat(attributes.get(stringKey("opus.applicationName")), is(appName));
        assertThat(attributes.get(stringKey("opus.applicationId")), is(appId));
        assertThat(attributes.get(stringKey("opus.deploymentId")), is(deploymentId));
        assertThat(attributes.get(stringKey("opus.ownerId")), is(ownerId));
        assertThat(attributes.get(stringKey("opus.contextualOwnerId")), is(ownerId));
        assertThat(attributes.get(stringKey("opus.licensePlate")), is(licensePlate));
        assertThat(attributes.get(stringKey("opus.messageService")), is(messageService));
        assertThat(attributes.get(stringKey("opus.messageType")), is(messageType));
        assertThat(attributes.get(stringKey("opus.msgProcessingIdentifier")), is(msgProcessingIdentifier));
    }

    @Test
    public void testStartSpan() {
        var attributes = Attributes.builder().put("opus.messageService", "message-service").build();
        SpanBuilder spanBuilder = mock(SpanBuilder.class);
        Span span = mock(Span.class);

        when(spanBuilder.setAllAttributes(attributes)).thenReturn(spanBuilder);
        when(spanBuilder.startSpan()).thenReturn(span);
        var result = TracingUtils.startSpan(spanBuilder, attributes);
        assertThat(result, is(span));
        verify(spanBuilder).setAllAttributes(attributes);
        verify(spanBuilder).startSpan();
    }
}
