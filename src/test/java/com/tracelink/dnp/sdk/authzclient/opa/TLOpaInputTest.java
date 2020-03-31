package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;
import junit.framework.TestCase;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;

import java.util.Map;

public class TLOpaInputTest extends TestCase {

    @Test
    public void testToJsonFormatWithExtraData() {
        Long curTime = System.currentTimeMillis();
        String authzToken = "{\"principal\":{\"user\":{},\"membership\":[],\"company\":[],\"accessrole\":[]}," +
                "\"environment\":{\"currentTime\":" + curTime + ",\"dataSpace\":\"test\",\"environmentName\":\"Olympus\"," +
                "\"clusterName\":\"XXX\",\"applicationName\":\"NAA\"},\"action\":{\"fromMethod\":\"gateway\"," +
                "\"currentMethod\":\"xde:read-screen:v1\"}}";

        String randomKey = RandomStringUtils.randomAlphanumeric(10);
        String randomVal = RandomStringUtils.randomAlphanumeric(10);
        JsonObject extraData = new JsonObject(Map.of(randomKey, randomVal));
        TLOpaInput input = new TLOpaInput(authzToken, extraData);
        JsonObject inputJson = input.toJson();
        assertNotNull(inputJson.getJsonObject("input"));
        assertNotNull(inputJson.getJsonObject("input").getJsonObject("authorization"));
        assertNotNull(inputJson.getJsonObject("input").getJsonObject("data"));

        assertEquals(inputJson.getJsonObject("input").getJsonObject("data").getString(randomKey), randomVal);
        assertEquals(inputJson.getJsonObject("input").getJsonObject("authorization")
                .getJsonObject("environment").getLong("currentTime"), curTime);
    }

    @Test
    public void testToJsonFormatWithNoExtraData() {
        Long curTime = System.currentTimeMillis();
        String authzToken = "{\"principal\":{\"user\":{},\"membership\":[],\"company\":[],\"accessrole\":[]}," +
                "\"environment\":{\"currentTime\":" + curTime + ",\"dataSpace\":\"test\",\"environmentName\":\"Olympus\"," +
                "\"clusterName\":\"XXX\",\"applicationName\":\"NAA\"},\"action\":{\"fromMethod\":\"gateway\"," +
                "\"currentMethod\":\"xde:read-screen:v1\"}}";

        TLOpaInput input = new TLOpaInput(authzToken);
        JsonObject inputJson = input.toJson();
        assertNotNull(inputJson.getJsonObject("input"));
        assertNotNull(inputJson.getJsonObject("input").getJsonObject("authorization"));
        assertNull(inputJson.getJsonObject("input").getJsonObject("data"));

        assertEquals(inputJson.getJsonObject("input").getJsonObject("authorization")
                .getJsonObject("environment").getLong("currentTime"), curTime);
    }

    @Test
    public void testToJsonFormatWithOnlyExtraData() {
        String randomKey = RandomStringUtils.randomAlphanumeric(10);
        String randomVal = RandomStringUtils.randomAlphanumeric(10);
        JsonObject extraData = new JsonObject(Map.of(randomKey, randomVal));
        TLOpaInput input = new TLOpaInput(extraData);
        JsonObject inputJson = input.toJson();
        assertNotNull(inputJson.getJsonObject("input"));
        assertNull(inputJson.getJsonObject("input").getJsonObject("authorization"));
        assertNotNull(inputJson.getJsonObject("input").getJsonObject("data"));

        assertEquals(inputJson.getJsonObject("input").getJsonObject("data").getString(randomKey), randomVal);
    }
}
