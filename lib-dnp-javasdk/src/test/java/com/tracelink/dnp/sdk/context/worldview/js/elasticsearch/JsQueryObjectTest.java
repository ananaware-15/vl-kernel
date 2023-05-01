package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.utils.ResourceUtils;

import junit.framework.TestCase;

import org.junit.Assert;
import org.junit.Test;

import io.vertx.core.json.JsonObject;

public class JsQueryObjectTest{

    @Test(expected = BadRequestException.class)
    public void testInValidQueryObjectSchemaIdsType() throws BadRequestException {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdsType.data.json");
        JsonObject jsonObject = new JsonObject(inputQueryObjectJson);
            JsQueryObject.toQueryObject(jsonObject);


    }

    @Test(expected = BadRequestException.class)
    public void testInValidQueryObjectSchemaIdType() throws BadRequestException {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdType.data.json");
        JsonObject jsonObject = new JsonObject(inputQueryObjectJson);
        JsQueryObject.toQueryObject(jsonObject);


    }
}