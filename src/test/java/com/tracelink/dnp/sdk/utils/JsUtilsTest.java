package com.tracelink.dnp.sdk.utils;

import org.junit.Test;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

public class JsUtilsTest {

    @Test
    public void loadModuleDefinitionFull() {
        JsUtils.loadModuleDefinition(JsUtils.getJarResourceFullPath("js/module1"))
                .onSuccess(moduleDefinition -> {
                    assertThat(moduleDefinition.getModuleInformation(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleInformation().getEntry(), is("mod.js"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().size(), is(2));
                    assertThat(moduleDefinition.getModuleInformation().getUses().get(0),
                            is("application-manager:create-application:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getUses().get(1),
                            is("environment-manager:read-deployment-information:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().size(), is(1));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().get(0),
                            is("demo:bye-world:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes().size(), is(1));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes()
                            .get(0), is("demo:world:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getPolicies().size(), is(2));
                    assertThat(moduleDefinition.getModuleInformation().getPolicies().get(0), is("deny:user1"));
                    assertThat(moduleDefinition.getModuleInformation().getPolicies().get(1), is("allow:user2"));
                    assertThat(moduleDefinition.getModuleInformation().getProxyEvents().size(), is(1));
                    assertThat(moduleDefinition.getModuleInformation().getProxyEvents().get(0).getInput(), is("application-manager:create-application:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getProxyEvents().get(0).getOutput(), is("application-manager:create-application-response:v1"));
                    assertThat(moduleDefinition.getModuleInformation().getProxyEvents().get(0).getPolicies().size(), is(2));

                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getHandler(), is("/handlers/handler1.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getInput(), is("demo:hello-world:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getOutput(), is("demo:hello-world-response:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getUses().get(0), is("app:hello:v2"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getUses().get(1), is("app:hello:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getPolicies().get(0), is("Write:Deny:tracelink-user, Read:Allow:tracelink-user"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(0).getPolicies().get(1), is("CRUDQB:Deny-test-user"));

                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getHandler(), is("/handlers/handler2.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getInput(), is("demo:bye-world:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getOutput(), is("demo:bye-world-response:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getUses().get(0), is("app:hello:v2"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getUses().get(1), is("app:hello:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getPolicies().get(0), is("Write:Allow:Prometheus-user, Read:Allow:Prometheus-user"));
                    assertThat(moduleDefinition.getHandlersInformation().getEventHandlers().get(1).getPolicies().get(1), is("CRUDQB:Allow-test-user"));

                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getMessageType(), is("applicationId:objectTypeId:logicalMessageTopicId:name"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getMessageService(), is("applicationId:name:messagePipelineId:messageServiceType"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getHandler(), is("/handler/messageHandler.js"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getUses().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getUses().get(0), is("demo:hello:v2"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getUses().get(1), is("demo:bye:v2"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getPolicies().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getPolicies().get(0), is("Browse:Allow:*, Read:Allow:*"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getPolicies().get(1), is("CRUDQB:Allow:prometheus-user"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getFromState(), is("Begin"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getToState(), is("Original"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getObjectType(), is("test-workflow:testDocument:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(0).getDefaultSubscription(), is(true));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getFromState(), is("Original"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getToState(), is("draft"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getObjectType(), is("test-workflow:testDocument:v1"));
                    assertThat(moduleDefinition.getHandlersInformation().getMessageHandlers().get(0).getTransitions().get(1).getDefaultSubscription(), is(true));

                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getFromState(), is("BEGIN"));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getToState(), is("END"));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getUses().size(), is(2));
                    assertThat(moduleDefinition.getHandlersInformation().getConditionEventHandlers().get(0).getHandler(), is("/handler/condition.js"));

                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().size(), is(1));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getFromState(), is("BEGIN"));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getToState(), is("END"));
                    assertThat(moduleDefinition.getHandlersInformation().getTransitionEventHandlers().get(0).getUses().size(), is(2));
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
                    assertThat(moduleDefinition.getModuleInformation().getEntry(), is(DEFAULT_JS_APP_MODULE));
                    assertThat(moduleDefinition.getModuleInformation().getUses().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getCustomActions().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getDataObjects().getTypes().size(), is(0));
                    assertThat(moduleDefinition.getModuleInformation().getPolicies().size(), is(0));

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
}