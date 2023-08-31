package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

public class MessageHelperTest {

    @Test
    public void testGetSetRemove() {
        assertThat(MessageHelper.getPublishTimestamp(null), is(0L));

        JsonObject data = new JsonObject();
        assertThat(MessageHelper.getPublishTimestamp(data), is(0L));

        MessageHelper.setPublishTimestampNow(data);
        assertThat(data.isEmpty(), is(false));
        assertThat(MessageHelper.getPublishTimestamp(data), is(not(0L)));

        MessageHelper.removePublishTimestamp(data);
        assertThat(data.isEmpty(), is(true));
        assertThat(MessageHelper.getPublishTimestamp(data), is(0L));
    }
}
