package com.tracelink.tde.sdk.annotations;

import com.tracelink.tde.api.annotation.TLEventHandler;

import java.io.File;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.net.URL;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.function.Predicate;

/***
 * Support processing for annotations.
 */
public class AnnotationProcessor {

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     * @param packageName
     * @param annotationClass
     * @return
     * @throws IOException
     * @throws ClassNotFoundException
     */
    public List<Class> findAnnotatedClasses(String packageName, Class<? extends Annotation> annotationClass  ) throws IOException, ClassNotFoundException {
        return getClassesRecursive(packageName, (c) -> {
            return c.getAnnotation(annotationClass) != null;
        });
    }

    /**
     * Returns the annotation for the class.
     * @param clazz
     * @param annotationClass
     * @param <T>
     * @return
     */
    public <T> T getAnnotation(Class clazz, Class<? extends Annotation> annotationClass) {
        return (T) clazz.getAnnotation( annotationClass );
    }

    /**
     * Scans all classes accessible from the context class loader which belong to the given package and subpackages.
     *
     * @param packageName The base package
     * @return The classes
     * @throws ClassNotFoundException
     * @throws IOException
     */
    private List<Class> getClassesRecursive(String packageName, Predicate<? super Class> predicate )
            throws ClassNotFoundException, IOException {
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        assert classLoader != null;
        String path = packageName.replace('.', '/');
        Enumeration<URL> resources = classLoader.getResources(path);
        List<File> dirs = new ArrayList<File>();
        while (resources.hasMoreElements()) {
            URL resource = resources.nextElement();
            dirs.add(new File(resource.getFile()));
        }
        ArrayList<Class> classes = new ArrayList<Class>();
        for (File directory : dirs) {
            classes.addAll(findClasses(directory, packageName, predicate));
        }
        return classes;
    }

    /**
     * Recursive method used to find all classes in a given directory and subdirs.
     *
     * @param directory   The base directory
     * @param packageName The package name for classes found inside the base directory
     * @return The classes
     * @throws ClassNotFoundException
     */
    private List<Class> findClasses(File directory, String packageName, Predicate<? super Class> predicate) throws ClassNotFoundException {
        List<Class> classes = new ArrayList<Class>();
        if (!directory.exists()) {
            return classes;
        }
        File[] files = directory.listFiles();
        for (File file : files) {
            if (file.isDirectory()) {
                assert !file.getName().contains(".");
                classes.addAll(findClasses(file, packageName + "." + file.getName(), predicate));
            } else if (file.getName().endsWith(".class")) {

                Class c = Class.forName(packageName + '.' + file.getName().substring(0, file.getName().length() - 6));
                if ( predicate.test(c)) {
                    classes.add(c);
                }
            }
        }
        return classes;
    }

}
