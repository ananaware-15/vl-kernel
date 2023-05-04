package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, GenericBrowseEventHandlerRx.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericBrowseEventHandlerRxTest {
    @Mock
    protected DnpContextRx context;

    @Mock
    protected ContextLogger contextLogger;

    protected GenericTLObject entryObject;

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);

        WvClientRx wvClientRx = mock(WvClientRx.class);

        try {
            PowerMockito.whenNew(WvClientRx.class)
                    .withArguments(any(DnpContextRx.class), any(EventUtils.DataObjectEventType.class))
                    .thenReturn(wvClientRx);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        ReadResult readResult = mock(ReadResult.class);

        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);

        entryObject = new GenericTLObject()
                .with("numberType", 1)
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));

        when(readResult.documents()).thenReturn(List.of(readResultEntry));

        when(wvClientRx.queryAll(anyString(), anyString()))
                .thenReturn(Single.just(readResult));
    }
    @Test
    public void processEventSuccess() {
        String dataObject = "test:test";
        GenericBrowseEventHandlerRx browseEventHandlerRx = new GenericBrowseEventHandlerRx(dataObject);

        browseEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();
    }
}
