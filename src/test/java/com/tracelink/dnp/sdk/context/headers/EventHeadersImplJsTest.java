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
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLAuthzTokenFactory.class})
public class EventHeadersImplJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/headers/headersImplTest.js";
    private static final String CM_1_NODE_ID = uuid();
    private static final String CM_2_NODE_ID = uuid();
    private static final String AM_APP_NAME = "pim";
    private static final String PN_NAME = "pn";
    private static final String AM_ROLE_1_NODE_ID = uuid();
    private static final String AM_ROLE_2_NODE_ID = uuid();
    private static final String PERM_NAME = "permission";
    private static final String STACK_APP_NAME = "pie";
    private static final String STACK_EVENT_TOPIC = "pie:verify:v1";

    private static final CallStackEntry.CallStackEntryType STACK_ENTRY_TYPE = CallStackEntry.CallStackEntryType.EVENT;

    private static final int CM_SIZE = 2;
    private static final int AM_SIZE = 1;
    private static final int PNM_SIZE = 1;
    private static final int ROLE_SIZE = 2;
    private static final int PERM_SIZE = 1;
    private static final int STACK_SIZE = 1;

    @Spy
    private DnpContextRx contextSpy;

    private JsTestEntity jsEntity;

    public EventHeadersImplJsTest() {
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
        permissions.add(new PermissionImpl().withPermissionName(PERM_NAME));

        // Mock roles
        List<AccessRole> appRoles = new ArrayList<>();
        appRoles.add(new AccessRoleImpl().withNetworkNodeId(AM_ROLE_1_NODE_ID).withPermissions(permissions));
        appRoles.add(new AccessRoleImpl().withNetworkNodeId(AM_ROLE_2_NODE_ID).withPermissions(permissions));

        // Mock application memberships
        List<ApplicationMembership> applicationMemberships = new ArrayList<>();
        applicationMemberships.add(new ApplicationMembershipImpl()
                .withApplicationName(AM_APP_NAME).withRoles(appRoles));
        TLCollection<ApplicationMembership> applicationMembershipCollection =
                new TLCollectionImpl<>(applicationMemberships);

        // Mock process network memberships
        List<ProcessNetworkMembership> processNetworkMemberships = new ArrayList<>();
        processNetworkMemberships.add(new ProcessNetworkMembershipImpl().withProcessNetworkName(PN_NAME)
                .withRoles(appRoles));
        TLCollection<ProcessNetworkMembership> processNetworkMembershipCollection =
                new TLCollectionImpl<>(processNetworkMemberships);

        // Mock call stack
        List<CallStackEntry> callStack = new ArrayList<>();
        callStack.add(new CallStackEntryImpl()
                .withAppName(STACK_APP_NAME)
                .withEventTopic(STACK_EVENT_TOPIC)
                .withType(STACK_ENTRY_TYPE));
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
    public void testCompanyMemberships() {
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
    public void testApplicationMemberships() {
        String message = "getApplicationMemberships";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> JsonObject.fromJson(resp)
                        .onSuccess(json -> {
                            assertThat(json.getInteger("size"), is(AM_SIZE));
                            assertThat(json.getString("name"), is(AM_APP_NAME));
                            assertThat(json.getInteger("rolesSize"), is(ROLE_SIZE));
                            assertThat(json.getString("roleNodeId1"), is(AM_ROLE_1_NODE_ID));
                            assertThat(json.getString("roleNodeId2"), is(AM_ROLE_2_NODE_ID));
                            assertThat(json.getInteger("permissionsSize"), is(PERM_SIZE));
                            assertThat(json.getString("permissionName"), is(PERM_NAME));
                        }))
                .test().assertNoErrors();
    }

    @Test
    public void testProcessNetworkMemberships() {
        String message = "getProcessNetworkMemberships";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> JsonObject.fromJson(resp)
                        .onSuccess(json -> {
                            assertThat(json.getInteger("size"), is(PNM_SIZE));
                            assertThat(json.getString("name"), is(PN_NAME));
                            assertThat(json.getInteger("rolesSize"), is(ROLE_SIZE));
                            assertThat(json.getString("roleNodeId1"), is(AM_ROLE_1_NODE_ID));
                            assertThat(json.getString("roleNodeId2"), is(AM_ROLE_2_NODE_ID));
                            assertThat(json.getInteger("permissionsSize"), is(PERM_SIZE));
                            assertThat(json.getString("permissionName"), is(PERM_NAME));
                        }))
                .test().assertNoErrors();
    }

    @Test
    public void testCallStack() {
        String message = "getCallStack";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> JsonObject.fromJson(resp)
                        .onSuccess(json -> {
                            assertThat(json.getInteger("size"), is(STACK_SIZE));
                            assertThat(json.getString("appName"), is(STACK_APP_NAME));
                            assertThat(json.getString("eventTopic"), is(STACK_EVENT_TOPIC));
                            assertThat(json.getString("type"), is(STACK_ENTRY_TYPE.toString()));
                        }))
                .test().assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
