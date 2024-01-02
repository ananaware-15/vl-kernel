package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class MessageHelperTest {

    @Test
    public void testGetSetRemove() {
        assertThat(MessageHelper.getSequenceNumber(null), is(0L));

        // Verify sequence number is 0 if not found
        JsonObject data = new JsonObject();
        assertThat(MessageHelper.getSequenceNumber(data), is(0L));

        // Verify sequence number is 1 the very first time
        MessageHelper.setSequenceNumberNext("testGetSetRemove", data);
        assertThat(data.isEmpty(), is(false));
        assertThat(MessageHelper.getSequenceNumber(data), is(1L));

        // Verify sequence number can be removed from the data
        MessageHelper.removeSequenceNumber(data);
        assertThat(data.isEmpty(), is(true));
        assertThat(MessageHelper.getSequenceNumber(data), is(0L));
    }

    @Test
    public void testSetIncrements() {
        String address = "testSetIncrements";

        // Verify sequence number is 1 the very first time and increments each time after
        for (long expect = 1; expect < 10; expect++) {
            JsonObject data = new JsonObject().put("testName", "testSetIncrements").put("expect", expect);
            MessageHelper.setSequenceNumberNext(address, data);

            long seq = MessageHelper.getSequenceNumber(data);
            if (seq != expect) {
                System.out.printf("Incorrect sequence number %d, expecting %d : %s", seq, expect, data);
            }
            assertThat(seq, is(expect));
        }
    }
}
