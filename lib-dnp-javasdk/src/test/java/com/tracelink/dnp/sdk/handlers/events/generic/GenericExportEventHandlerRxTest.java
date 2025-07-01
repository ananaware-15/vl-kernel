package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.fileimportexportmanager.exportoperationrequestmessagev1.FileImportExportManagerExportOperationRequestMessageV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.FileImportExportManagerSaveFileTransferHistoryResponseV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.MutateOperationResultEntryTypeDef;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;

import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.BUSINESS_OBJECT_REQUIRED;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.EXPORT_OPERATION_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.EXPORT_OPERATION_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.INVALID_DELAY;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.MAX_RESULTS_INVALID;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.PAGE_SIZE_INVALID;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.QUERY_REQUIRED;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.RETURNED_FIELDS_REQUIRED;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx.DEFAULT_RETURNED_FIELDS;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({S3Utils.class, TLDBDelegator.class, GenericDownloadEventHandlerRx.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericExportEventHandlerRxTest {

    @Mock
    protected DnpContextRxImpl context;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected ModuleContext moduleContext;

    protected GenericTLObject entryObject;

    private static final TransportClientRx transportClient = mock(TransportClientRx.class);
    private static final MessageClientRx messageClient = mock(MessageClientRx.class);
    private static final EventClientRx eventClient = mock(EventClientRx.class);
    private static final Headers headers = mock(Headers.class);
    private static final EventHeaders eventHeaders = mock(EventHeaders.class);
    private static final String DATA_OBJECT = "test:test:v1";
    private static GenericExportEventHandlerRx handler = new GenericExportEventHandlerRx(DATA_OBJECT);

    @Before
    public void beforeEach() {
        context = mock(DnpContextRxImpl.class);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);

        when(context.getModuleContext()).thenReturn(moduleContext);
        when(moduleContext.getApplicationId()).thenReturn("applicationId");

        when(context.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.businessObject()).thenReturn("test:test");
        when(eventHeaders.baseObjectType()).thenReturn("test:test");
        when(eventHeaders.processNetworkId()).thenReturn("processNetworkId");
        when(context.transport()).thenReturn(transportClient);
        when(transportClient.messages()).thenReturn(messageClient);
        when(messageClient.sendRequest(anyString(), anyString(), any(TLObject.class)))
                .thenReturn(Completable.complete());

        when(transportClient.events()).thenReturn(eventClient);
        when(eventClient.send(anyString(), anyString(), any(), eq(FileImportExportManagerSaveFileTransferHistoryResponseV1.class)))
                .thenReturn(Single.just(new FileImportExportManagerSaveFileTransferHistoryResponseV1()
                        .withCreated(List.of(new MutateOperationResultEntryTypeDef()
                                .withId("id")
                                .withDataVersion(1)))));
        handler = new GenericExportEventHandlerRx(DATA_OBJECT);

        Clock clock = Clock.fixed(Instant.parse("2021-02-03T04:05:06Z"), ZoneId.of("UTC"));
        handler.CLOCK = clock;

    }

    public com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data fullPayload() {
        return new com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data()
                .withObjectIds(List.of("id1"))
                .withQueryString("*")
                .withSortString("sortString")
                .withTransform("transformName:1")
                .withDelayMsecs(100F)
                .withPageSize(100F)
                .withMaxResults(1000F)
                .withExportName("My Export")
                .withReturnedFields("a,b")
                .withMessageServiceName("myService");
    }

    @Test
    public void testSuccess() {
        // Prepare your test data
        var payload = fullPayload()
                .withObjectIds(null)
                .withAdditionalProperty("foo", "bar");

        // Create ArgumentCaptors for the three arguments
        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> messageServiceCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> payloadCaptor = ArgumentCaptor.forClass(TLObject.class);

        // Execute the method that should call sendRequest
        Json.convertValue(payload, GenericTLObject.class).toSingle()
                .flatMap(tlObject -> handler.processEvent(context, tlObject))
                .test()
                .assertNoErrors()
                .dispose();

        // Verify and capture the arguments
        verify(messageClient).sendRequest(
            messageTypeCaptor.capture(),
            messageServiceCaptor.capture(),
            payloadCaptor.capture()
        );

        // Now you can assert on the captured values
        assertEquals(EXPORT_OPERATION_MESSAGE_TYPE, messageTypeCaptor.getValue());
        assertEquals(EXPORT_OPERATION_MESSAGE_SERVICE, messageServiceCaptor.getValue());

        var request = Json.convertValue(payloadCaptor.getValue(), FileImportExportManagerExportOperationRequestMessageV1.class).get().getData();

        assertEquals("myService", request.getMessageServiceName());
        assertEquals("My Export", request.getExportName());
        assertEquals("test_export_20210203T040506Z.json", request.getFileName());
        assertEquals(0, request.getObjectIds().size());
        assertEquals("*", request.getQueryString());
        assertEquals("sortString", request.getSortString());
        assertEquals("a,b",request.getReturnedFields());
        assertEquals(100, (int) request.getPageSize());
        assertEquals(100, (int) request.getDelayMsecs());
        assertEquals(1000, (int) request.getMaxResults());
        assertEquals("transformName", request.getTransformName());
        assertEquals(1, (int) request.getTransformVersion());
        assertEquals("{\"foo\":\"bar\"}", request.getApplicationData());

        // Add assertions for the payload content
        // For example:
        // assertEquals("expected_value", capturedPayload.get("some_key"));
    }
    
    @Test
    public void getTransformName() {
        assertEquals(null, handler.getTransformName(null));
        assertEquals("foo", handler.getTransformName("foo"));
        assertEquals("foo", handler.getTransformName("foo:1"));
        assertEquals("foo:1", handler.getTransformName("foo:1:2"));
    }

    @Test
    public void getTransformVersion() {
        assertEquals(null, handler.getTransformVersion(null));
        assertEquals(null, handler.getTransformVersion("foo"));
        assertEquals((Integer) 1, handler.getTransformVersion("foo:1"));
        assertEquals((Integer) 2, handler.getTransformVersion("foo:1:2"));

    }

    @Test
    public void testComputeFileName() {
        Clock clock = Clock.fixed(Instant.parse("2021-02-03T04:05:06Z"), ZoneId.of("UTC"));
        handler.CLOCK = clock;

        assertEquals("test_export_20210203T040506Z.json", handler.computeFileName(context));

        when(eventHeaders.businessObject()).thenReturn("test");
        assertEquals("test_export_20210203T040506Z.json", handler.computeFileName(context));

        when(eventHeaders.businessObject()).thenReturn("");
        assertEquals("export_20210203T040506Z.json", handler.computeFileName(context));

        when(eventHeaders.businessObject()).thenReturn(null);
        assertEquals("export_20210203T040506Z.json", handler.computeFileName(context));

        handler.CLOCK = null;
        assertEquals("export.json", handler.computeFileName(context));

    }

    @Test
    public void testValidateQueryOrIds() {
        // only one of objectIds or queryString
        handler.validate(context, fullPayload())
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(QUERY_REQUIRED)
                .dispose();
        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withQueryString(""))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(QUERY_REQUIRED)
                .dispose();
        handler.validate(context, fullPayload()
                        .withObjectIds(null))
                .test()
                .assertNoErrors()
                .dispose();
        handler.validate(context, fullPayload()
                        .withQueryString(null))
                .test()
                .assertNoErrors()
                .dispose();

    }

    @Test
    public void testDelay() {
        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(-1F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(INVALID_DELAY)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(501F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(INVALID_DELAY)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(0F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(INVALID_DELAY)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(null))
                .test()
                .assertNoErrors()
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(1F))
                .test()
                .assertNoErrors()
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withDelayMsecs(500F))
                .test()
                .assertNoErrors()
                .dispose();

        when(eventHeaders.businessObject()).thenReturn(null);
        handler.validate(context, fullPayload())
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(BUSINESS_OBJECT_REQUIRED)
                .dispose();

    }

    @Test
    public void testReturnedRequired() {
        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withReturnedFields(null))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(RETURNED_FIELDS_REQUIRED)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null))
                .test()
                .assertNoErrors()
                .assertValue(fullPayload()
                        .withObjectIds(null)
                        .withReturnedFields(fullPayload().getReturnedFields()))
                .dispose();

        handler.validate(context, fullPayload()
                        .withQueryString(null)
                        .withReturnedFields(null))
                .test()
                .assertNoErrors()
                .assertValue(fullPayload()
                        .withQueryString(null)
                        .withReturnedFields(DEFAULT_RETURNED_FIELDS))
                .dispose();
    }


    @Test
    public void testPageSize() {
        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withPageSize(null))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(PAGE_SIZE_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withPageSize(-1F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(PAGE_SIZE_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withPageSize(0F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(PAGE_SIZE_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withPageSize(1F))
                .test()
                .assertNoErrors()
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withPageSize(1000F))
                .test()
                .assertNoErrors()
                .dispose();

        handler.validate(context, fullPayload()
                        .withQueryString(null)
                        .withPageSize(null))
                .test()
                .assertNoErrors()
                .dispose();
    }


    @Test
    public void testMaxResults() {
        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withMaxResults(null))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(MAX_RESULTS_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withMaxResults(-1F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(MAX_RESULTS_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withMaxResults(0F))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage(MAX_RESULTS_INVALID)
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withMaxResults(1F))
                .test()
                .assertNoErrors()
                .dispose();

        handler.validate(context, fullPayload()
                        .withObjectIds(null)
                        .withMaxResults(1000F))
                .test()
                .assertNoErrors()
                .dispose();
    }

}