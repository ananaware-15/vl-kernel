/*
 * Copyright 2019 Red Hat, Inc.
 *
 *  All rights reserved. This program and the accompanying materials
 *  are made available under the terms of the Eclipse Public License v1.0
 *  and Apache License v2.0 which accompanies this distribution.
 *
 *  The Eclipse Public License is available at
 *  http://www.eclipse.org/legal/epl-v10.html
 *
 *  The Apache License v2.0 is available at
 *  http://www.opensource.org/licenses/apache2.0.php
 *
 *  You may elect to redistribute this code under either of these licenses.
 */

package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Value;

import java.util.HashMap;
import java.util.Map;

public abstract class AbstractStructuredClone implements StructuredClone {

    public Object cloneObject(Value objToBeCloned) {
        return cloneObject(objToBeCloned, new HashMap<>());
    }

    protected Object cloneObject(Value objToBeCloned, Map<Object, Object> dejaVu) {
        // null
        if (objToBeCloned == null || objToBeCloned.isNull()) {
            return null;
        }

        // circular
        if (dejaVu.containsKey(objToBeCloned)) {
            return dejaVu.get(objToBeCloned);
        }

        // primitives
        if (objToBeCloned.isNumber()) {
            return objToBeCloned.as(Number.class);
        }
        if (objToBeCloned.isBoolean()) {
            return objToBeCloned.asBoolean();
        }
        if (objToBeCloned.isString()) {
            return objToBeCloned.asString();
        }

        // temporal types
        if (objToBeCloned.isInstant()) {
            return objToBeCloned.asInstant();
        }
        if (objToBeCloned.isDate()) {
            return objToBeCloned.asDate();
        }
        if (objToBeCloned.isTime()) {
            return objToBeCloned.asTime();
        }
        if (objToBeCloned.isTimeZone()) {
            return objToBeCloned.asTimeZone();
        }
        if (objToBeCloned.isDuration()) {
            return objToBeCloned.asDuration();
        }

        // others
        return langageSpecificCloneObject(objToBeCloned, dejaVu);
    }

    protected abstract Object langageSpecificCloneObject(Value objToBeCloned, Map<Object, Object> dejaVu);
}