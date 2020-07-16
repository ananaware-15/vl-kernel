package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLAuthzTokenFactoryTest {

    @Mock
    private ContextLogger logger;

    @Mock
    private DnpContextBuilder builder;

    @Before
    public void beforeEach() {
        logger = PowerMockito.mock(ContextLogger.class);
        builder = PowerMockito.mock(DnpContextBuilder.class);
        PowerMockito.when(builder.getLogger()).thenReturn(logger);
    }

    @Test
    public void testGetTokenClientForLocal() {
        System.setProperty("local", "true");

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        Try<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);
        assertThat(clientTry.isSuccess(), is(true));

        TLAuthzTokenClient client = clientTry.get();
        assertThat(client.getUserId(), is(not(emptyOrNullString())));
        assertThat(client.getUserEmail(), is(not(emptyOrNullString())));
        assertThat(client.getNetworkNodeId(), is(not(emptyOrNullString())));
    }

    @Test
    public void testGetTokenClientForRemote() {
        System.setProperty("local", "false");

        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(
                        new HeaderContextV2()
                                .withAuthzToken("I'm really a valid token...")
                );
        PowerMockito.when(builder.getHeader()).thenReturn(headers);

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        Try<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);
        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(NullPointerException.class)));
    }

    @Test
    public void testGetTokenClientForRemoteEmptyToken() {
        System.setProperty("local", "false");

        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2().withAuthzToken(""));
        PowerMockito.when(builder.getHeader()).thenReturn(headers);

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        Try<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);
        assertThat(clientTry.isSuccess(), is(true));

        TLAuthzTokenClient client = clientTry.get();
        assertThat(client.getUserId(), is(""));
        assertThat(client.getUserEmail(), is(""));
        assertThat(client.getNetworkNodeId(), is(""));
    }
}
