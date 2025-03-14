package com.tracelink.dnp.kernel;

import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class MessageRegistriesTest {

    @Test
    public void testInitAndGet() {
        MessageRegistries.init();
        Pair<MPFMessagePipelineManagerRegistry, Map<String, TLMessageHandlerRegistry>> info = MessageRegistries.get();

        assertThat(info, is(notNullValue()));
        assertThat(info.getLeft(), is(notNullValue()));
        assertThat(info.getRight(), is(notNullValue()));
    }
}
