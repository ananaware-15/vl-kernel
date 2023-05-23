package com.tracelink.dnp.sdk.graal;

import org.junit.Test;

import java.util.Collections;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class GraalConsumerTest {

    @Test
    public void testAndThen() {
        GraalEngine.GraalConsumer<StringBuilder> consumer1 = (bld) -> bld.append("consumer1-");
        GraalEngine.GraalConsumer<StringBuilder> consumer2 = (bld) -> bld.append("consumer2-");

        StringBuilder builder = new StringBuilder("start-");
        Collections.singletonList(builder).forEach(consumer1.andThen(consumer2));
        builder.append("end");

        String[] parts = builder.toString().split("-");
        assertThat(parts[0], is("start"));
        assertThat(parts[1], is("consumer1"));
        assertThat(parts[2], is("consumer2"));
        assertThat(parts[3], is("end"));
    }
}
