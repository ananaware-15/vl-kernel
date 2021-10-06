/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

/**
 * Transition Snippet
 *
 * @param {*} commonTransitionObject - Common Transition object
 */
function triggerCondition(dnpContext, commonTransitionObject) {

    var isTransitionSuccessful = true;

    /* Transition Logic */
    dnpContext.log().info(string.concat("I am the **TRANSITION** javascript and I have executed! \r\n",
            JSON.stringify(commonTransitionObject)));

    return isTransitionSuccessful;
}
