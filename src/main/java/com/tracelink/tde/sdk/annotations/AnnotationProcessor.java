package com.tracelink.tde.sdk.annotations;

import com.tracelink.tde.api.annotation.TLEventHandler;

import java.io.File;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
    private List<Class> getClassesRecursive(String packageName, Predicate<? super Class> predicate)
            throws ClassNotFoundException, IOException {

        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        String path = packageName.replace('.', '/');

        return classLoader.resources(path)
                .map(resource -> new File(resource.getFile()))
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(x -> x.stream())
                .collect(Collectors.toList());
    }

    /**
     * Recursive method used to find all classes in a given directory and subdirs.
     *
     * @param fileDir   The base directory
     * @param packageName The package name for classes found inside the base directory
     * @return The classes
     * @throws
     */
    private List<Class> findClasses(File fileDir, String packageName, Predicate<? super Class> predicate) {

        final Optional<Class> aClass = Optional.ofNullable(fileDir)
                .filter(File::exists)
                .filter(File::isFile)
                .map(file -> file.getName())
                .filter(name -> name.endsWith(".class"))
                .map(x -> toClass(packageName));

        if ( aClass.isPresent() ) {
            List<Class> classes = new ArrayList<>();
            classes.add( aClass.get() );
            return classes;
        }

        List<Class> classes = Stream.of(fileDir.listFiles())
                .map(dir -> findClasses(dir, packageName + "." + dir.getName(), predicate))
                .filter(Objects::nonNull)
                .flatMap(x -> x.stream())
                .filter(file -> predicate.test(file))
                .collect(Collectors.toList());
        return classes;
    }


    private Class toClass( String packageName ) {
        Class c = null;
        try {
            //c = Class.forName(packageName + '.' + fileDir.getName().substring(0, fileDir.getName().length() - 6));
            c = Class.forName(packageName.substring(0, packageName.length()-6) );
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        return c;
    }


}
