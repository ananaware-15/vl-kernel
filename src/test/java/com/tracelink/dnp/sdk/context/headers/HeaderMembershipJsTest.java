package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class HeaderMembershipJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/headers/headerMembershipTest.js";

    @Spy
    private DnpContextRx contextSpy;

    private JsTestEntity jsEntity;

    public HeaderMembershipJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        List<CompanyMembership> companyMemberships = new ArrayList<>();
        companyMemberships.add(new CompanyMembershipImpl().withNetworkNodeId("12345"));
        //companyMemberships.add(new CompanyMembershipImpl().withNetworkNodeId("12346"));

        List<CallStackEntry> callStack = new ArrayList<>();
        callStack.add(new CallStackEntryImpl().withAppName("pie"));

        var eventHeaders = Mockito.mock(EventHeadersImpl.class);
        Mockito.when(eventHeaders.companyMemberships()).thenReturn(companyMemberships);
        Mockito.when(eventHeaders.companyMembershipsJs()).thenCallRealMethod();
        Mockito.when(eventHeaders.stack()).thenReturn(callStack);

        var headers = Mockito.mock(HeadersImpl.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        contextSpy = Mockito.spy(dnpContext);
        Mockito.when(contextSpy.headers()).thenReturn(headers);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void testGetMemberships() {
        String message = "getMemberships";
        HelloRequest request = new HelloRequest(message);
        asyncExecute(request).doOnSuccess(resp -> System.out.println("done")).test().assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
