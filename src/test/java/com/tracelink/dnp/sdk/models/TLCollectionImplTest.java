package com.tracelink.dnp.sdk.models;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.collections4.ListUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class, FeatureToggleClient.class})
public class TLCollectionImplTest extends JsTestBase {
    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/headers/tlCollectionTest.js";

    private List<String> permissions;
    private JsTestEntity jsEntity;

    public TLCollectionImplTest() {
        super(SCRIPT_LOCATION);

        System.setProperty("local", "true");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        ContextLogger childLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        List<String> appPermissions = dnpContext.headers().event().applicationMemberships().stream()
                .flatMap(mem -> mem.roles().stream())
                .flatMap(role -> role.permissions().stream())
                .map(Permission::displayName)
                .collect(Collectors.toList());

        List<String> pnPermissions = dnpContext.headers().event().processNetworkMemberships().stream()
                .flatMap(mem -> mem.roles().stream())
                .flatMap(role -> role.permissions().stream())
                .map(Permission::displayName)
                .collect(Collectors.toList());

        permissions = ListUtils.union(appPermissions, pnPermissions);
        jsEntity = createEntity();
    }

    @Test
    public void testToArray() {
        String testName = "testToArray";
        Single.just(testName)
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .doOnSuccess(res -> {
                    assertThat(res.containsKey("permissions"), is(true));
                    List<String> perms =
                            res.getJsonArray("permissions").stream().map(String.class::cast).collect(Collectors.toList());
                    assertThat(perms.size(), is(permissions.size()));
                    assertThat(perms, is(permissions));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testIterate() {
        String testName = "testIterate";
        Single.just(testName)
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .doOnSuccess(res -> {
                    assertThat(res.containsKey("permissions"), is(true));
                    List<String> perms =
                            res.getJsonArray("permissions").stream().map(String.class::cast).collect(Collectors.toList());
                    assertThat(perms.size(), is(permissions.size()));
                    assertThat(perms, is(permissions));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testJava() {
        List<String> perms = Lists.newArrayList();

        for (var membership : dnpContext.headers().event().applicationMemberships()) {
            for (var role : membership.roles()) {
                for (var permission : role.permissions()) {
                    perms.add(permission.displayName());
                }
            }
        }

        for (var membership : dnpContext.headers().event().processNetworkMemberships()) {
            for (var role : membership.roles()) {
                for (var permission : role.permissions()) {
                    perms.add(permission.displayName());
                }
            }
        }

        assertThat(perms, is(permissions));
    }

    private String createEvent(String testName) {
        Map<String, Object> event = Map.of(
                "testName", testName
        );

        return Json.encode(event).orElse("");
    }
}
