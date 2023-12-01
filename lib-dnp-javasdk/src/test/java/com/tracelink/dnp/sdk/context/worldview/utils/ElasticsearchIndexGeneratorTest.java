package com.tracelink.dnp.sdk.context.worldview.utils;

import org.junit.Assert;
import org.junit.Test;

import java.text.ParseException;
import java.util.List;

/**
 * Test class for validating the behavior of {@link ElasticsearchIndexGenerator}.
 */
public class ElasticsearchIndexGeneratorTest {

    /**
     * Test case for the {@link ElasticsearchIndexGenerator#generateIndices(long, long)} method.
     *
     * @throws ParseException If an error occurs while parsing timestamps.
     */
    @Test
    public void generateIndices() throws ParseException {
        long fromTimestamp = 1385053847000L; // 21 November 2013
        long toTimestamp = 1701079986000L; // 27 November 2023

        List<String> indices = ElasticsearchIndexGenerator.generateIndices(fromTimestamp, toTimestamp);

        System.out.println(indices);

        Assert.assertEquals(58, indices.size()); // Adjust the expected value based on your use case

        // Validate some specific indices
        Assert.assertEquals("*write_once-2013.11.20-*", indices.get(0));
        Assert.assertEquals("*write_once-2013.11.21-*", indices.get(1));
        Assert.assertEquals("*write_once-2013.12.*", indices.get(11));
        Assert.assertEquals("*write_once-2014.*", indices.get(12));
        Assert.assertEquals("*write_once-2023.11.27-*", indices.get(57));
    }
}
