package com.tracelink.dnp.sdk.models.moduledef;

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
    private boolean disableTranslation = false;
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

    public boolean isDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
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
                return disableTranslation;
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
                .appendSuper(super.equals(obj))
                .append(input, that.input)
                .append(output, that.output)
                .append(disableTranslation, that.disableTranslation)
                .append(extendedTypeNames, that.extendedTypeNames)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .appendSuper(super.hashCode())
                .append(input)
                .append(output)
                .append(disableTranslation)
                .append(extendedTypeNames)
                .toHashCode();
    }
}
