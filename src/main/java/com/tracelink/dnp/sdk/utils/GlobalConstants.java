/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;

import java.util.Arrays;
import java.util.List;

/**
 * Class to hold global constants.
 * Created on 07JUL2020
 *
 * @author jlaske
 */
public class GlobalConstants {
    public static final String CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED = "Cross Region has not been implemented";

    //todo:Add post transition event hanler TLNK-16950
    public static final List<Class> COMMON_EVENT_HANDLERS = Arrays.asList(
            CommonConditionEventHandler.class
    );

    //todo:Add post transition event hanler name TLNK-16950
    public static final List<String> COMMON_EVENT_TOPICS = Arrays.asList(
            "common:condition:v1"
    );

}
