package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.utils.ResourceUtils;
import org.junit.Test;

import io.vertx.core.json.JsonObject;

/**
 * This file to test functions of JsQueryObject class.
 */
public class JsQueryObjectTest{

    /**
     * This test is verify BadRequestException is thrown when schemaIds is an invalid data type
     * @throws BadRequestException when schemaIds is an invalid data type
     */
    @Test(expected = BadRequestException.class)
    public void testInValidQueryObjectSchemaIdsType() throws BadRequestException {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdsType.data.json");
        JsonObject jsonObject = new JsonObject(inputQueryObjectJson);
            JsQueryObject.toQueryObject(jsonObject);


    }

    /**
     * This test is verify BadRequestException is thrown when schemaId is an invalid data type
     * @throws BadRequestException when schemaId is an invalid data type
     */
    @Test(expected = BadRequestException.class)
    public void testInValidQueryObjectSchemaIdType() throws BadRequestException {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdType.data.json");
        JsonObject jsonObject = new JsonObject(inputQueryObjectJson);
        JsQueryObject.toQueryObject(jsonObject);


    }
}