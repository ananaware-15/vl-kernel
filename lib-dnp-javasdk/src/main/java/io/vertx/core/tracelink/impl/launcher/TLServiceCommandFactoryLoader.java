/*
 * Copyright (c) 2011-2019 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
 * which is available at https://www.apache.org/licenses/LICENSE-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
 */

package io.vertx.core.tracelink.impl.launcher;

import io.vertx.core.ServiceHelper;
import io.vertx.core.spi.launcher.CommandFactory;
import io.vertx.core.spi.launcher.CommandFactoryLookup;
import io.vertx.core.tracelink.spi.launcher.TLCommandFactory;
import io.vertx.core.tracelink.spi.launcher.TLCommandFactoryLookup;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Looks for command factories using a service loader.
 *
 * @author Clement Escoffier <clement@apache.org>
 */
public class TLServiceCommandFactoryLoader implements TLCommandFactoryLookup {

    private Collection<TLCommandFactory> commands;

    /**
     * Creates a new instance of {@link TLServiceCommandFactoryLoader} using the classloader having loaded the
     * {@link TLServiceCommandFactoryLoader} class.
     */
    public TLServiceCommandFactoryLoader() {
        this.commands = ServiceHelper.loadFactories(TLCommandFactory.class, getClass().getClassLoader());
    }

    /**
     * Creates a new instance of {@link TLServiceCommandFactoryLoader} using specified classloader.
     */
    public TLServiceCommandFactoryLoader(ClassLoader loader) {
        this.commands = ServiceHelper.loadFactories(TLCommandFactory.class, loader);
    }

    @Override
    public Collection<TLCommandFactory<?>> lookup() {
        List<TLCommandFactory<?>> list = new ArrayList<>();
        commands.stream().forEach(list::add);
        return list;
    }

}
