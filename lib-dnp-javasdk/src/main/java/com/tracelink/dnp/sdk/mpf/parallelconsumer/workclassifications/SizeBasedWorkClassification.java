/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications;

import java.util.List;

/**
 * Size based work classification class for size based work queue manager that process records based
 * on total message size
 * <p>
 * Created by Bill Pham on 18MAR2025
 */
public class SizeBasedWorkClassification extends WorkClassification {

    private int lowerBoundInKb;
    private final boolean isDefaultProcessorClass;

    /**
     * Classification for a specific work classification and number of processors.
     *
     * @param className                 Name of class of work
     * @param numberOfProcessors        Number of processors to create for this classification
     * @param whiteListedClasses        White listed classes to pull work from if classification doesn't have work
     * @param lowerBoundInKb            lower bound in kb to classify records
     * @param isDefaultProcessorClass   whether the classification is default
     */
    public SizeBasedWorkClassification(String className, int numberOfProcessors, List<String> whiteListedClasses,
                                       int lowerBoundInKb, boolean isDefaultProcessorClass) {
        super(className, numberOfProcessors);
        this.setWhiteListedClasses(whiteListedClasses);
        this.lowerBoundInKb = lowerBoundInKb;
        this.isDefaultProcessorClass = isDefaultProcessorClass;
    }

    public int getLowerBoundInKb() {
        return lowerBoundInKb;
    }

    public void setLowerBoundInKb(int lowerBoundInKb) {
        this.lowerBoundInKb = lowerBoundInKb;
    }

    public boolean isDefaultProcessorClass() {
        return isDefaultProcessorClass;
    }
}
