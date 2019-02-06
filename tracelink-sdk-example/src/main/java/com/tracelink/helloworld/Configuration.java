package com.tracelink.helloworld;

import com.tracelink.sdk.annotation.TLConfiguration;
import com.tracelink.sdk.annotation.TLValue;

@TLConfiguration
public class Configuration {

    @TLValue( key="myConfiguration" )
    String name = "defaultValue";

}
