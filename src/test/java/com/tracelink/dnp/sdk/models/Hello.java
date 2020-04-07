package com.tracelink.dnp.sdk.models;

import java.util.Random;

public class Hello {
    private static Random random = new Random();

    private String strValue = "This is rand " + rand();
    private int intValue = rand();

    public String getStrValue() {
        return strValue;
    }

    public void setStrValue(String strValue) {
        this.strValue = strValue;
    }

    public int getIntValue() {
        return intValue;
    }

    public void setIntValue(int intValue) {
        this.intValue = intValue;
    }

    private static int rand() {
        return random.nextInt(100);
    }
}
