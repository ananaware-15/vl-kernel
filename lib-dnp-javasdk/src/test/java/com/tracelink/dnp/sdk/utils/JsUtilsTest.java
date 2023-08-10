package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import io.vertx.micrometer.backends.BackendRegistries;
import org.graalvm.polyglot.Value;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class, JsUtils.class, Value.class})
public class JsUtilsTest extends JsTestBase {

    @Test
    public void loadModuleDefinitionFull() {
        JsUtils.loadModuleDefinition(JsUtils.getJarResourceFullPath("js/module1"))
                .onSuccess(moduleDefinition -> {
                    assertThat(moduleDefinition.getModuleInformation(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getModuleFileName(), is("mod.js"));
                    assertThat(moduleDefinition.getModuleInformation().getUses(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getTypes().size(), is(1));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getTypes().get(0),
                            is("application-manager:create-application:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getRelationships().size(), is(1));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getRelationships().get(0),
                            is("application-manager:projectImplementsApplication:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getActions().size(), is(3));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getActions().get(0),
                            is("environment-manager:read-deployment-information:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getActions().get(1),
                            is("application-manager:read-application:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getActions().get(2),
                            is("environment-manager:get-deployment-info:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().size(), is(3));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().get(0),
                            is("tde:start-build:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().get(1),
                            is("tde:read-build:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().get(2),
                            is("metadata-manager:get-schema:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes().size(), is(2));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes()
                            .get(0), is("demo:hello:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes()
                            .get(1), is("test-workflow:testDocument:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getRelationships().size(),
                            is(1));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getRelationships()
                            .get(0), is("demo:wnvContainsWorld:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getEnforcementPoints().size(), is(3));
                    assertThat(moduleDefinition.getModuleInformation().getEnforcementPoints().get(0), is("createApplicationPolicy"));
                    assertThat(moduleDefinition.getModuleInformation().getEnforcementPoints().get(1), is("applicationManagerPolicy"));
                    assertThat(moduleDefinition.getModuleInformation().getEnforcementPoints().get(2), is("readProjectPolicy"));
                    assertThat(moduleDefinition.getModuleInformation().getPermissions().size(), is(2));

                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getHandler(), is("/handlers/handler1.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getInput(), is("demo:hello-world:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getOutput(), is("demo:hello-world-response:v1"));

                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getHandler(), is("/handlers/handler2.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getInput(), is("demo:bye-world:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getOutput(), is("demo:bye-world-response:v1"));

                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getMessageType(), is("applicationId:objectTypeId:logicalMessageTopicId:name"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getMessageService(), is("applicationId:name:messagePipelineId:messageServiceType"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getHandler(), is("/handler/messageHandler.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getFromState(), is("Begin"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getToState(), is("Original"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getDefaultSubscription(), is(true));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getFromState(), is("Original"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getToState(), is("draft"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getDefaultSubscription(), is(true));

                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getFromState(), is("BEGIN"));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getToState(), is("END"));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getHandler(), is("/handler/condition.js"));

                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getFromState(), is("BEGIN"));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getToState(), is("END"));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getHandler(), is("/handler/transition.js"));
                })
                .onFailure(ex -> {
                    ex.printStackTrace();
                    fail(ex.toString());
                });
    }

    @Test
    public void loadModuleDefinitionPartial() {
        JsUtils.loadModuleDefinition(JsUtils.getJarResourceFullPath("js/module2"))
                .onSuccess(moduleDefinition -> {
                    assertThat(moduleDefinition.getModuleInformation(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getUses(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getTypes().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getRelationships().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getUses().getActions().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes().size(), is(0));

                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getHandler(), is("/handlers/handler3.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getInput(), is("demo:hello-world3:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getOutput(), is("demo:hello-world3-response:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getHandler(), is("/handlers/handler4.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getInput(), is("demo:bye-world4:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getOutput(), is("demo:bye-world4-response:v1"));
                })
                .onFailure(ex -> {
                    ex.printStackTrace();
                    fail(ex.toString());
                });
    }

    @Test
    public void testJavaExceptionToErrorNoCommonsLib() {
        // Setup mocking
        // When toUncachedSource() returns null the code will go into the "Failed to create detailed JS Error" path
        // letting us test backwards compatibility
        PowerMockito.mockStatic(JsUtils.class);
        PowerMockito.when(JsUtils.javaExceptionToError(any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(JsUtils.toUncachedSource(anyString(), anyString())).thenReturn(null).thenCallRealMethod();
        PowerMockito.when(JsUtils.toUncachedSource(anyString(), anyString(), anyString())).thenCallRealMethod();

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        var contextRef = ContextPoolHelper.borrowContext();
        String message = "This\nerror\nis\n{expected}";
        Throwable throwable = new BadRequestException(message + "${7+7}");
        try {
            Value value = JsUtils.javaExceptionToError(contextRef.data(), logger, throwable);
            assertThat(value, is(notNullValue()));
            assertThat(value.getMember("name").asString(), is(BadRequestException.class.getName()));
            assertThat(value.getMember("message").asString(), is(message + "{7+7}"));
            assertThat(value.getMember("stack").asString(), startsWith(BadRequestException.class.getSimpleName() + ": " + message.replaceAll("\n", " ")));
        } finally {
            contextRef.release();
        }
    }

    @Test
    public void testJsErrorToExceptionJs() {
        String name = "NotFoundException";
        String message = "Expected not found";

        Value value = PowerMockito.mock(Value.class);
        PowerMockito.when(value.hasMember(anyString())).thenReturn(true);
        PowerMockito.when(value.getMember("name")).thenReturn(Value.asValue(name));
        PowerMockito.when(value.getMember("message")).thenReturn(Value.asValue(message));

        Throwable th = JsUtils.jsErrorToException(value);
        assertThat(th, is(notNullValue()));
        assertThat(th, is(instanceOf(NotFoundException.class)));
        assertThat(th.getMessage(), is(message));
    }

    @Test
    public void testJsErrorToExceptionJava() {
        String message = "Expected not found";
        RuntimeException exception = new RuntimeException(new NotFoundException(message));

        Value value = PowerMockito.mock(Value.class);
        PowerMockito.when(value.throwException()).thenThrow(exception);

        Throwable th = JsUtils.jsErrorToException(value);
        assertThat(th, is(notNullValue()));
        assertThat(th, is(instanceOf(NotFoundException.class)));
        assertThat(th.getMessage(), is(message));
    }
}