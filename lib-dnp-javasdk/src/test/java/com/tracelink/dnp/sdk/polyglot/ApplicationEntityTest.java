package com.tracelink.dnp.sdk.polyglot;

import org.junit.Before;
import org.junit.Test;

import java.util.Collections;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class ApplicationEntityTest extends PolyglotTestBase {

    private final String name = "TestEntity";
    private final String filename = "main.js";
    private ApplicationEntity applicationEntity;

    public ApplicationEntityTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/simple"));
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        applicationEntity = new ApplicationEntity(Language.JavaScript,
                name,
                rootDirectory.resolve(filename),
                Collections.singletonList("handleEvent"));
    }

    @Test
    public void testGetName() {
        assertThat(applicationEntity.getName(), is(name));
    }

    @Test
    public void testBuildSource() {
        PolyglotSource source = applicationEntity.buildSource(fileSystem);
        assertThat(source, is(notNullValue()));
        assertThat(source.getName(), is(filename));
    }
}
