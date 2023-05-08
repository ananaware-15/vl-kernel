package com.tracelink.dnp.sdk.graal;

import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class GraalFunctionTest {

    @Test
    public void testAndThen() {
        GraalFunction<StringBuilder, StringBuilder> funct1 = (bld) -> bld.append("function1-");
        GraalFunction<StringBuilder, StringBuilder> funct2 = (bld) -> bld.append("function2-");

        StringBuilder builder = new StringBuilder("start-");
        String result = funct1.andThen(funct2).apply(builder).append("end").toString();
        String[] parts = result.split("-");
        assertThat(parts[0], is("start"));
        assertThat(parts[1], is("function1"));
        assertThat(parts[2], is("function2"));
        assertThat(parts[3], is("end"));
    }
}
