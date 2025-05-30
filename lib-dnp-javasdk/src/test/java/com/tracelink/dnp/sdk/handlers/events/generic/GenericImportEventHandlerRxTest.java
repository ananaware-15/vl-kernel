package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.FileImportExportManagerSaveFileTransferHistoryResponseV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.MutateOperationResultEntryTypeDef;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;


@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({S3Utils.class, TLDBDelegator.class, GenericImportEventHandlerRx.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericImportEventHandlerRxTest {

    @Mock
    protected DnpContextRxImpl context;

    @Mock
    protected ModuleContext moduleContext;;

    @Mock
    protected ContextLogger contextLogger;

    protected GenericTLObject entryObject;
    private static final TransportClientRx transport = mock(TransportClientRx.class);
    private static final EventClientRx eventClient = mock(EventClientRx.class);;
    private static final MessageClientRx messages = mock(MessageClientRx.class);
    private static final S3ClientRx s3 = mock(S3ClientRx.class);
    private static final Headers headers = mock(Headers.class);
    private static final EventHeaders eventHeaders = mock(EventHeaders.class);
    private static final String DATA_OBJECT = "test:test:v1";
    private static GenericImportEventHandlerRx handler = new GenericImportEventHandlerRx(DATA_OBJECT);

    @Before
    public void beforeEach() {
        context = mock(DnpContextRxImpl.class);

        entryObject = new GenericTLObject()
                .with("importName", "abc")
                .with("importFile", "123");

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);


        when(context.getModuleContext()).thenReturn(moduleContext);
        when(moduleContext.getApplicationId()).thenReturn("applicationId");

        when(context.transport()).thenReturn(transport);
        when(transport.events()).thenReturn(eventClient);
        when(transport.messages()).thenReturn(messages);
        when(eventClient.send(anyString(), anyString(), any(), eq(FileImportExportManagerSaveFileTransferHistoryResponseV1.class)))
                .thenReturn(Single.just(new FileImportExportManagerSaveFileTransferHistoryResponseV1()
                        .withCreated(List.of(new MutateOperationResultEntryTypeDef()
                                .withId("id")
                                .withDataVersion(1)))));

        when(context.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.businessObject()).thenReturn("test:test");
        when(eventHeaders.baseObjectType()).thenReturn("test:test");
        when(eventHeaders.processNetworkId()).thenReturn("processNetworkId");
    }

    @Test
    public void processEventBadRequestForNotSpecifyingBothFailure() {
        String dataObject = "test:test:v1";

        GenericImportEventHandlerRx handler = new GenericImportEventHandlerRx(dataObject);
        handler.processEvent(context, entryObject)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains("Exactly one of b2bTransactionTypeName or messageServiceName must be specified."));

    }

    @Test
    public void processEventSuccess(){
        String dataObject = "test:test:v1";
        entryObject.put("transform", "abc:123");
        entryObject.put("messageServiceName", "xyz");

        when(context.transport()).thenReturn(transport);
        when(context.transport().messages()).thenReturn(messages);
        when(context.transport().messages().sendRequest(any(), any(), any())).thenReturn(Completable.complete());

        GenericImportEventHandlerRx handler = new GenericImportEventHandlerRx(dataObject);
        handler.processEvent(context, entryObject)
                .test()
                .assertNoErrors();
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

}
