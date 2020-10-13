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
                    assertThat(moduleDefinition.getModuleAnnotationData(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleAnnotationData().getEntry(), is("mod.js"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getUses().size(), is(2));
                    assertThat(moduleDefinition.getModuleAnnotationData().getUses().get(0), is("application-manager:create-application:v1"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getUses().get(1), is("environment-manager:read-deployment-information:v1"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getCustomActions().size(), is(1));
                    assertThat(moduleDefinition.getModuleAnnotationData().getCustomActions().get(0), is("demo:bye-world:v1"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getDataObjects().size(), is(1));
                    assertThat(moduleDefinition.getModuleAnnotationData().getDataObjects().get(0), is("demo:world:v1"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getPolicies().size(), is(2));
                    assertThat(moduleDefinition.getModuleAnnotationData().getPolicies().get(0), is("deny:user1"));
                    assertThat(moduleDefinition.getModuleAnnotationData().getPolicies().get(1), is("allow:user2"));

                    assertThat(moduleDefinition.getHandlers().size(), is(2));
                    assertThat(moduleDefinition.getHandlers().get(0).getHandler(), is("/handlers/handler1.js"));
                    assertThat(moduleDefinition.getHandlers().get(0).getInput(), is("demo:hello-world:v1"));
                    assertThat(moduleDefinition.getHandlers().get(0).getOutput(), is("demo:hello-world-response:v1"));
                    assertThat(moduleDefinition.getHandlers().get(1).getHandler(), is("/handlers/handler2.js"));
                    assertThat(moduleDefinition.getHandlers().get(1).getInput(), is("demo:bye-world:v1"));
                    assertThat(moduleDefinition.getHandlers().get(1).getOutput(), is("demo:bye-world-response:v1"));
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
                    assertThat(moduleDefinition.getModuleAnnotationData(), is(notNullValue()));
                    assertThat(moduleDefinition.getModuleAnnotationData().getEntry(), is(DEFAULT_JS_APP_MODULE));
                    assertThat(moduleDefinition.getModuleAnnotationData().getUses().size(), is(0));
                    assertThat(moduleDefinition.getModuleAnnotationData().getCustomActions().size(), is(0));
                    assertThat(moduleDefinition.getModuleAnnotationData().getDataObjects().size(), is(0));
                    assertThat(moduleDefinition.getModuleAnnotationData().getPolicies().size(), is(0));

                    assertThat(moduleDefinition.getHandlers().size(), is(2));
                    assertThat(moduleDefinition.getHandlers().get(0).getHandler(), is("/handlers/handler3.js"));
                    assertThat(moduleDefinition.getHandlers().get(0).getInput(), is("demo:hello-world3:v1"));
                    assertThat(moduleDefinition.getHandlers().get(0).getOutput(), is("demo:hello-world3-response:v1"));
                    assertThat(moduleDefinition.getHandlers().get(1).getHandler(), is("/handlers/handler4.js"));
                    assertThat(moduleDefinition.getHandlers().get(1).getInput(), is("demo:bye-world4:v1"));
                    assertThat(moduleDefinition.getHandlers().get(1).getOutput(), is("demo:bye-world4-response:v1"));
                })
                .onFailure(ex -> {
                    ex.printStackTrace();
                    fail(ex.toString());
                });
    }
}