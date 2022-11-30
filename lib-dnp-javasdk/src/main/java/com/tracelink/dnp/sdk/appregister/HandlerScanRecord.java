package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.moduledef.HandlerInfo;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public interface HandlerScanRecord<T extends HandlerInfo<T>> extends ScanRecord {
    T getHandlerInfo();

    /**
     * Indicates whether some other object is "equal to" this one.
     *
     * @param other - The reference object with which to compare
     * @return {@code true} if this object is the same as the reference object; {@code false} otherwise
     */
    default boolean isEqual(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof HandlerScanRecord)) {
            return false;
        }

        HandlerScanRecord<?> that = (HandlerScanRecord<?>) other;
        return getHandlerInfo().equals(that.getHandlerInfo());
    }

    /**
     * Returns a hash code value for the object.
     *
     * @return A hash code value for this object
     */
    default int getHashCode() {
        return new HashCodeBuilder(17, 37)
                .append(getHandlerInfo())
                .toHashCode();
    }
}
