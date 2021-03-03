package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.TLCollection;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.accessrole.AccessRoleImpl;
import com.tracelink.dnp.sdk.context.headers.membership.accessrole.PermissionImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.module.TLCollectionImpl;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.*;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLAuthzTokenFactory.class})
public class HeadersImplTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/headers/headersImplTest.js";
    private static final String CM_1_NODE_ID = uuid();
    private static final String CM_2_NODE_ID = uuid();

    private static final int CM_SIZE = 2;

    @Spy
    private DnpContextRx contextSpy;

    private JsTestEntity jsEntity;

    public HeadersImplTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        // Mock company memberships
        List<CompanyMembership> companyMemberships = new ArrayList<>();
        companyMemberships.add(new CompanyMembershipImpl().withNetworkNodeId(CM_1_NODE_ID));
        companyMemberships.add(new CompanyMembershipImpl().withNetworkNodeId(CM_2_NODE_ID));
        TLCollection<CompanyMembership> companyMembershipCollection = new TLCollectionImpl<>(companyMemberships);

        // Mock permissions
        List<Permission> permissions = new ArrayList<>();
        permissions.add(new PermissionImpl().withPermissionName("permission"));

        // Mock roles
        List<AccessRole> appRoles = new ArrayList<>();
        appRoles.add(new AccessRoleImpl().withNetworkNodeId("12347").withPermissions(permissions));
        appRoles.add(new AccessRoleImpl().withNetworkNodeId("12348").withPermissions(permissions));

        // Mock application memberships
        List<ApplicationMembership> applicationMemberships = new ArrayList<>();
        applicationMemberships.add(new ApplicationMembershipImpl().withApplicationName("pim").withRoles(appRoles));
        TLCollection<ApplicationMembership> applicationMembershipCollection =
                new TLCollectionImpl<>(applicationMemberships);

        // Mock process network memberships
        List<ProcessNetworkMembership> processNetworkMemberships = new ArrayList<>();
        processNetworkMemberships.add(new ProcessNetworkMembershipImpl().withProcessNetworkName("pn")
                .withRoles(appRoles));
        TLCollection<ProcessNetworkMembership> processNetworkMembershipCollection =
                new TLCollectionImpl<>(processNetworkMemberships);

        // Mock call stack
        List<CallStackEntry> callStack = new ArrayList<>();
        callStack.add(new CallStackEntryImpl().withAppName("pie"));
        TLCollection<CallStackEntry> callStackCollection = new TLCollectionImpl<>(callStack);

        var eventHeaders = Mockito.mock(EventHeadersImpl.class);
        Mockito.when(eventHeaders.companyMemberships()).thenReturn(companyMembershipCollection);
        Mockito.when(eventHeaders.applicationMemberships()).thenReturn(applicationMembershipCollection);
        Mockito.when(eventHeaders.processNetworkMemberships()).thenReturn(processNetworkMembershipCollection);
        Mockito.when(eventHeaders.stack()).thenReturn(callStackCollection);

        var headers = Mockito.mock(HeadersImpl.class);
        Mockito.when(headers.event()).thenReturn(eventHeaders);

        contextSpy = Mockito.spy(dnpContext);
        Mockito.when(contextSpy.headers()).thenReturn(headers);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void testGetCompanyMemberships() {
        String message = "getCompanyMemberships";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> JsonObject.fromJson(resp)
                        .onSuccess(json -> {
                            assertThat(json.getInteger("size"), is(CM_SIZE));
                            assertThat(json.getString("networkNodeId1"), is(CM_1_NODE_ID));
                            assertThat(json.getString("networkNodeId2"), is(CM_2_NODE_ID));
                        }))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testGetApplicationMemberships() {
        String message = "getApplicationMemberships";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request).doOnSuccess(resp -> {
            assertThat(1, is(1)); // todo put values in response
        }).test().assertNoErrors();
    }

    @Test
    public void testGetProcessNetworkMemberships() {
        String message = "getProcessNetworkMemberships";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request).doOnSuccess(resp -> {
            assertThat(1, is(1)); // todo put values in response
        }).test().assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
