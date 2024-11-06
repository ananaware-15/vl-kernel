package com.tracelink.dnp.kernel;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.deploy.DeploymentData;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.IsolatingClassLoader;
import org.apache.commons.lang3.StringUtils;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TLLoaderManager {
    public static class ClassLoaderHolder {
        final String group;
        final ClassLoader loader;
        final AtomicInteger refCount = new AtomicInteger(0);
        String deploymentId;

        ClassLoaderHolder(String group, ClassLoader loader) {
            this.group = group;
            this.loader = loader;
        }

        public ClassLoader getLoader() {
            return loader;
        }

        public String getDeploymentId() {
            return deploymentId;
        }

        public void setDeploymentId(String deploymentId) {
            this.deploymentId = deploymentId;
        }

        public void incrementRefCount() {
            refCount.incrementAndGet();
        }

        public boolean decrementRefCount() {
            return refCount.decrementAndGet() == 0;
        }
    }

    private final Map<String, ClassLoaderHolder> classLoaders = new ConcurrentHashMap<>();

    /**
     * <strong>IMPORTANT</strong> - Isolation groups are not supported on Java 9+ because the application classloader
     * is not an URLClassLoader anymore. Thus we can't extract the list of jars to configure the IsolatedClassLoader.
     *
     * @param dd     - Deployment data
     * @param logger - Context logger
     * @return Class loader holder
     */
    public ClassLoaderHolder getClassLoader(DeploymentData dd, ContextLogger logger) {
        String isolationGroup = dd.getIsoGroup();
        ClassLoaderHolder holder;
        if (isolationGroup == null) {
            return null;
        } else {
            // IMPORTANT -
            // Isolation groups are not supported on Java 9+, because the system classloader is not a URLClassLoader
            // anymore. Thus we can't extract the paths from the classpath and isolate the loading.
            holder = classLoaders.computeIfAbsent(isolationGroup, group -> {
                URLClassLoader classLoader = getCurrentClassLoader(logger);
                return new ClassLoaderHolder(group, TLLoaderManager.buildLoader(classLoader, dd));
            });
            holder.incrementRefCount();
        }
        return holder;
    }

    /**
     * Release the class loader holder.
     *
     * @param holder - Holder to release
     */
    public synchronized void release(ClassLoaderHolder holder) {
        if (holder.decrementRefCount()) {
            classLoaders.remove(holder.group);
            if (holder.loader instanceof Closeable) {
                try {
                    ((Closeable) holder.loader).close();
                } catch (IOException e) {
                    // log.debug("Issue when closing isolation group loader", e);
                }
            }
        }
    }

    private static ClassLoader buildLoader(URLClassLoader parent, DeploymentData dd) {
        List<URL> urls = new ArrayList<>();
        // Add any extra URLs to the beginning of the classpath
        List<String> extraClasspath = dd.getExtraClasspath();
        if (extraClasspath != null) {
            for (String pathElement : extraClasspath) {
                File file = new File(pathElement);
                try {
                    URL url = file.toURI().toURL();
                    urls.add(url);
                } catch (MalformedURLException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
        // And add the URLs of the Vert.x classloader
        urls.addAll(Arrays.asList(parent.getURLs()));
        return new IsolatingClassLoader(urls.toArray(new URL[0]), parent, null);
    }

    static URLClassLoader getCurrentClassLoader(ContextLogger logger) {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        ClassLoader parent = Optional.ofNullable(cl).map(ClassLoader::getParent)
                .orElseGet(TLLoaderManager.class::getClassLoader);

        if (!(cl instanceof URLClassLoader)) {
            // Use a thread from the IO pool to get the context classloader
            logger.warn("Invalid class loader [{}], trying IO thread classloader", cl);
            Try.run(() -> Thread.sleep(100));
            CountDownLatch countDownLatch = new CountDownLatch(1);
            AtomicReference<ClassLoader> clReference = new AtomicReference<>();
            Schedulers.io().scheduleDirect(() -> {
                clReference.set(Thread.currentThread().getContextClassLoader());
                countDownLatch.countDown();
            });
            boolean await = Try.of(() -> countDownLatch.await(30, TimeUnit.SECONDS))
                    .getOrElseGet(ex -> false);
            if (!await) {
                throw new IllegalStateException("Unable to obtain context classloader within 30 seconds");
            }
            cl = clReference.get();
            parent = Optional.ofNullable(cl).map(ClassLoader::getParent)
                    .orElseGet(TLLoaderManager.class::getClassLoader);
        }

        if (!(cl instanceof URLClassLoader)) {
            logger.warn("Invalid class loader [{}], creating direct", cl);
            URL url = Try.of(() -> Path.of("com.tracelink.dnp.sdk.TLLauncher").toAbsolutePath().toUri().toURL())
                    .getOrElseGet(ex -> null);
            cl = new URLClassLoader(new URL[] { url }, parent);
        }

        URLClassLoader urlClassLoader = (URLClassLoader) cl;
        logger.info("Created class loader with URLs {}", Arrays.toString(urlClassLoader.getURLs()));

        return urlClassLoader;
    }

    /**
     * Remove isolating classloader when the verticle is undeployed
     * @param depId - DeploymentId
     */
    public void removeByDeploymentId(String depId) {
        classLoaders.entrySet().stream()
                .filter(entry -> StringUtils.equalsIgnoreCase(entry.getValue().getDeploymentId(), depId))
                .findAny()
                .ifPresent(entry -> release(entry.getValue()));
    }

    /**
     * Get the class loader holders map.  Called by the unit tests.
     *
     * @return Class loader holders map
     */
    Map<String, ClassLoaderHolder> getClassLoaders() {
        return classLoaders;
    }
}
