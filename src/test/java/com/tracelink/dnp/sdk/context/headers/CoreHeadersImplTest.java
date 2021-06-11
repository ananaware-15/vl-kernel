package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.headers.CoreHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class CoreHeadersImplTest extends ContextTestHelper {

    private static final String USER_ID = uuid();
    private static final String USER_EMAIL = "foo@company";
    private static final String NETWORK_NODE_ID = uuid();

    private ModuleContext moduleContext;
    private ContextLogger logger;

    @Mock
    private TLAuthzTokenClient tokenClient;

    @Before
    public void beforeEach() {
        moduleContext = ModuleContext.builder().build();
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        tokenClient = PowerMockito.mock(TLAuthzTokenClient.class);
        PowerMockito.when(tokenClient.getUserId()).thenReturn(USER_ID);
        PowerMockito.when(tokenClient.getUserEmail()).thenReturn(USER_EMAIL);
        PowerMockito.when(tokenClient.getNetworkNodeId()).thenReturn(NETWORK_NODE_ID);
    }

    @Test
    public void testContextualOwner() {
        // contextualOwner() should default to ownerId() if not available in the header
        HeadersInternalRequestHeaderV2 requestHeader = createRequestHeader("foo")
                .withContextualOwner(null);

        CoreHeaders headers = new CoreHeadersImpl(moduleContext, requestHeader, tokenClient, logger);
        assertThat(headers.contextualOwner(), is(requestHeader.getContext().getOwnerId()));

        // set contextualOwner() and make sure the value is now readable
        requestHeader.withContextualOwner(uuid());
        assertThat(headers.contextualOwner(), is(requestHeader.getContextualOwner()));
    }
}
