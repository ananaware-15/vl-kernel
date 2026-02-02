package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class JavaScriptAppModuleEntityTest {

    @Test
    public void testConstruct() {
        JavaScriptAppModuleEntity entity = createEntity();
        assertThat(entity.getName(), is("/path/to/file"));
        assertThat(entity.getLanguage(), is(Language.JavaScript));
    }

    @Test
    public void testDecodeResponse() {
        JavaScriptAppModuleEntity entity = createEntity();
        assertThat(entity.decodeResponse("response"), is("response"));
    }

    private JavaScriptAppModuleEntity createEntity() {
        ModuleContext moduleContext = ModuleContext.builder().withDeployedAt("/tmp/tempdnp").build();
        String filename = "/path/to/file";
        List<String> defaultExports = Collections.emptyList();

        return new JavaScriptAppModuleEntity(moduleContext, filename, defaultExports);
    }
}
