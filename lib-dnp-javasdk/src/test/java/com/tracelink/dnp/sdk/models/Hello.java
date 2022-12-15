package com.tracelink.dnp.sdk.models;

import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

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

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;

        if (!(o instanceof Hello))
            return false;

        Hello hello = (Hello) o;

        return new EqualsBuilder()
                .append(intValue, hello.intValue)
                .append(strValue, hello.strValue)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(strValue)
                .append(intValue)
                .toHashCode();
    }

    private static int rand() {
        return random.nextInt(100);
    }
}
