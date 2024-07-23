package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.utils.ResourceUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * This file to test functions of JsQueryObject class.
 */
public class JsQueryObjectTest{

    /**
     * This test is verify BadRequestException is thrown when schemaIds is an invalid data type
     */
    @Test
    public void testInValidQueryObjectSchemaIdsType() {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdsType.data.json");
        TLJsonObject jsonObject = TLJsonObject.tlFromJson(inputQueryObjectJson).get();
        try{
            JsQueryObject.toQueryObject(jsonObject);
        } catch (BadRequestException e) {
            Assert.assertEquals("QueryObject has following data types mismatch: "
                    + "[/schemaIds instance type (string) does not match any allowed "
                    + "primitive type (allowed: [\"array\"]), /query/logicalOperator instance "
                    + "value (\"incorrect-logicalOperator\") not found in enum "
                    + "(possible values: [\"AND\",\"OR\"])]",e.getMessage());
        }
    }

    /**
     * This test is verify BadRequestException is thrown when schemaId is an invalid data type
     * @throws BadRequestException when schemaId is an invalid data type
     */
    @Test(expected = BadRequestException.class)
    public void testInValidQueryObjectSchemaIdType() throws BadRequestException {
        String inputQueryObjectJson = ResourceUtils
                .loadResource("data/open-search/InValidQueryObjectSchemaIdType.data.json");
        TLJsonObject jsonObject = TLJsonObject.tlFromJson(inputQueryObjectJson).get();
        JsQueryObject.toQueryObject(jsonObject);


    }
}