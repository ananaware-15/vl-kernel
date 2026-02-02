package com.tracelink.dnp.sdk.handlers;

import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.EventHandler;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class JavaScriptHandlerEntityTest {

    @Test
    public void testConstruct() {
        ModuleContext moduleContext = ModuleContext.builder().withDeployedAt("/tmp/tempdnp").build();
        EventHandler eventHandler = new EventHandler()
                .withInput("input")
                .withOutput("output")
                .withHandler("path/to/handler.js");
        List<String> defaultExports = Collections.emptyList();

        JavaScriptHandlerEntity<String> entity = new JavaScriptHandlerEntity<>(moduleContext, eventHandler, defaultExports, String.class);
        assertThat(entity.getName(), is("path/to/handler.js"));
        assertThat(entity.getLanguage(), is(Language.JavaScript));
        assertThat(entity.getLoggerName(), is("js.path.to.handler"));
    }
}
