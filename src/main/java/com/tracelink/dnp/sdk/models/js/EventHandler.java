package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLHandler;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.lang.annotation.Annotation;
import java.util.List;

@SuppressWarnings("unused")
public class EventHandler extends HandlerInfo<EventHandler> {
    private String input;
    private String output;
    private boolean disableTranslate = false;
    private List<String> extendedTypeNames = Lists.newArrayList();

    EventHandler() {
    }

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public String getOutput() {
        return output;
    }

    public void setOutput(String output) {
        this.output = output;
    }

    public boolean isDisableTranslate() {
        return disableTranslate;
    }

    public void setDisableTranslate(boolean disableTranslate) {
        this.disableTranslate = disableTranslate;
    }

    public List<String> getExtendedTypeNames() {
        return extendedTypeNames;
    }

    public void setExtendedTypeNames(List<String> extendedTypeNames) {
        this.extendedTypeNames = extendedTypeNames;
    }

    /**
     * @return a TLHandler containing the info of this object.
     */
    public TLHandler toTLHandler() {
        return new TLHandler() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return TLHandler.class;
            }

            @Override
            public String input() {
                return input;
            }

            @Override
            public boolean disableTranslation() {
                return disableTranslate;
            }

            @Override
            public String output() {
                return output;
            }

            @Override
            public String[] publish() {
                return new String[0];
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] policies() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return enforcementPoints;
            }
        };
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof EventHandler)) {
            return false;
        }

        EventHandler that = (EventHandler) obj;
        return new EqualsBuilder()
                .append(input, that.input)
                .append(output, that.output)
                .append(handler, that.handler)
                .append(disableTranslate, that.disableTranslate)
                .append(enforcementPoints, that.enforcementPoints)
                .append(extendedTypeNames, that.extendedTypeNames)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(input)
                .append(output)
                .append(handler)
                .append(disableTranslate)
                .append(enforcementPoints)
                .append(extendedTypeNames)
                .toHashCode();
    }
}
