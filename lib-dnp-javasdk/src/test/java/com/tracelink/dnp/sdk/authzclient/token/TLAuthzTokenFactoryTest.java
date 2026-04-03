package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLAuthzTokenFactoryTest extends ContextTestHelper {

    @Mock
    private ContextLogger logger;

    @Mock
    private DnpContextBuilder builder;

    @Before
    public void beforeEach() {
        try {
            super.beforeEach();
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
        logger = UnitTestUtils.createUnitTestLogger(TLAuthzTokenFactory.class);
        builder = mock(DnpContextBuilder.class);
        when(builder.getLogger()).thenReturn(logger);
        ModuleContext moduleContext = ModuleContext.builder().build();
        when(builder.getModuleContext()).thenReturn(moduleContext);
    }

    @Test
    public void testGetTokenClientForLocal() {
        System.setProperty("local", "true");

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();
        var vaultKeyClient = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        when(builder.getVaultKeyLoader()).thenReturn(vaultKeyClient);
        Single<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(not(emptyOrNullString())));
                    assertThat(client.getUserEmail(), is(not(emptyOrNullString())));
                    assertThat(client.getNetworkNodeId(), is(not(emptyOrNullString())));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testGetTokenClientForRemoteUnauthorized() {
        System.setProperty("local", "false");

        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(
                        new HeaderContextV2()
                                .withAuthzToken("I'm really a valid token...")
                );
        when(builder.getHeader()).thenReturn(headers);
        var vaultKeyClient = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        when(builder.getVaultKeyLoader()).thenReturn(vaultKeyClient);

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        Single<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);

        clientTry.test()
                .assertError(exception ->
                        TokenValidationException.matchReason(exception,
                                TokenValidationException.Reason.INVALID_AUTHORIZATION_TOKEN_TYPE))
                .awaitDone(10, TimeUnit.SECONDS);

    }

    @Test
    public void testGetTokenClientForRemoteEmptyToken() {
        System.setProperty("local", "false");

        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2().withAuthzToken(""));
        when(builder.getHeader()).thenReturn(headers);

        TLAuthzTokenFactory factory = new TLAuthzTokenFactory();

        Single<TLAuthzTokenClient> clientTry = factory.getTokenClient(builder);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(""));
                    assertThat(client.getUserEmail(), is(""));
                    assertThat(client.getNetworkNodeId(), is(""));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }
}
