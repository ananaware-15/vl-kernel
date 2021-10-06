/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

/**
 * Condition Snippet
 *
 * @param {*} commonConditionObject - Common Condition object
 */
function evaluateCondition(dnpContext, commonConditionObject) {

    var isConditionSuccessful = true;

    /* Condition Logic */
    dnpContext.log().info(string.concat("I am the **CONDITION** javascript and I have executed! \r\n",
            JSON.stringify(commonConditionObject)));

    return isConditionSuccessful;
}
