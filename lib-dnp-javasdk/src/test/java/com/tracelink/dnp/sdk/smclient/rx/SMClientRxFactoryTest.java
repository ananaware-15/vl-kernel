package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sm.VaultClient;
import io.reactivex.Completable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({VaultClient.class, SMClientRxFactory.class})
public class SMClientRxFactoryTest {
    @Mock
    private ConfigurationClient configurationClient;

    @Mock
    private TransportClientRx transportClientRx;

    @Mock
    private DnpContextBuilder dnpContextBuilder;

    @Mock
    private DnpContextBuilder secondAppContext;


    @Mock
    private HeadersInternalRequestHeaderV2 headersInternalRequestHeaderV2;


    @Mock
    private HeadersInternalRequestHeaderV2 secondAppInternalHeader;

    @Mock
    private HeaderContextV2 headerContextV2;

    @Mock
    private HeaderContextV2 secondAppHeaderCtx;

    @Mock
    private ModuleContext moduleContext1;

    @Mock
    private ModuleContext moduleContext2;

    @Mock
    private VaultClient vaultClient;

    @Mock
    private ContextLogger logger;

    @Before
    public void beforeEach() throws Exception {
        when(dnpContextBuilder.getHeader()).thenReturn(headersInternalRequestHeaderV2);
        when(dnpContextBuilder.getLogger()).thenReturn(logger);
        when(dnpContextBuilder.getModuleContext()).thenReturn(moduleContext1);
        when(headersInternalRequestHeaderV2.getContext()).thenReturn(headerContextV2);
        when(moduleContext1.getApplicationName()).thenReturn("testApp2");
        when(headerContextV2.getAppName()).thenReturn("testApp");

        when(secondAppContext.getHeader()).thenReturn(secondAppInternalHeader);
        when(secondAppContext.getLogger()).thenReturn(logger);
        when(secondAppContext.getModuleContext()).thenReturn(moduleContext2);
        when(secondAppInternalHeader.getContext()).thenReturn(secondAppHeaderCtx);
        when(secondAppHeaderCtx.getAppName()).thenReturn("testApp2");
        when(moduleContext2.getApplicationName()).thenReturn("testApp2");
        SMClientRxFactory.resetSecretClientRx();

        vaultClient = mock(VaultClient.class);
        PowerMockito.whenNew(VaultClient.class).withAnyArguments().thenReturn(vaultClient);
    }

    @Test
    public void testGetInstance_clientEnabled() {
        when(configurationClient.getValue("enableSMClient", Boolean.class)).thenReturn(true);
        when(vaultClient.initialize()).thenReturn(Completable.complete());

        SMClientRxFactory.getInstance(dnpContextBuilder, transportClientRx, configurationClient)
                .test()
                .assertNoErrors();

        verify(vaultClient, times(1)).initialize();
        assertNotNull(SMClientRxFactory.getSecretClientRx(dnpContextBuilder.getModuleContext().getApplicationName()));
    }

    @Test
    public void testGetInstance_clientDisabled() {
        when(configurationClient.getValue("enableSMClient", Boolean.class)).thenReturn(false);
        when(vaultClient.initialize()).thenReturn(Completable.complete());

        SMClientRxFactory.getInstance(dnpContextBuilder, transportClientRx, configurationClient)
                .test()
                .assertNoErrors();

        verify(vaultClient, times(1)).initialize();
        assertNotNull(SMClientRxFactory.getSecretClientRx(dnpContextBuilder.getModuleContext().getApplicationName()));
    }

    @Test
    public void testGetInstance_initializeFailure() {
        when(configurationClient.getValue("enableSMClient", Boolean.class)).thenReturn(true);
        when(vaultClient.initialize()).thenReturn(Completable.error(new BadRequestException("Test exception")));

        SMClientRxFactory.getInstance(dnpContextBuilder, transportClientRx, configurationClient)
                .test()
                .assertError(BadRequestException.class);

        assertNull(SMClientRxFactory.getSecretClientRx(dnpContextBuilder.getModuleContext().getApplicationName()));
    }

    @Test
    public void testGetInstance_appBundle() {
        when(configurationClient.getValue("enableSMClient", Boolean.class)).thenReturn(true);
        when(vaultClient.initialize()).thenReturn(Completable.complete());
        SMClientRxFactory.getInstance(dnpContextBuilder, transportClientRx, configurationClient).subscribe();
        SMClientRxFactory.getInstance(dnpContextBuilder, transportClientRx, configurationClient)
                .test()
                .assertNoErrors();

        verify(vaultClient, times(1)).initialize();
    }
}
