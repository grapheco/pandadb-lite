package org.grapheco.pandadb.plugin;

import java.io.IOException;
import java.lang.annotation.Annotation;
import java.util.*;

public class PluginSystem {

    private final PluginLoader loader;
    private final AnnotationScanner scanner;

    private final HashMap<Class<? extends Annotation>, List<Class<?>>> allAnnotatedClasses = new HashMap<>();

    private final List<Class<? extends Annotation>> annotatedClassNames;

    public PluginSystem(String pluginPath, List<Class<? extends Annotation>>annotatedClassNames ) throws IOException {
        this.loader = new PluginLoader(pluginPath);
        this.scanner = new AnnotationScanner();
        this.annotatedClassNames = annotatedClassNames;
    }

    @SafeVarargs
    public PluginSystem(String pluginPath, Class<? extends Annotation>... annotatedClassNames ) throws IOException {
         this(pluginPath, Arrays.asList(annotatedClassNames));
    }

    public void loadAnnotatedClasses() {
        try {
            List<Class<?>> pluginClasses = loader.loadPlugins();
            for (Class<? extends Annotation> annotatedClass : annotatedClassNames) {
                List<Class<?>> annotatedClasses = scanner.findAnnotatedClasses(pluginClasses, annotatedClass);
                allAnnotatedClasses.put(annotatedClass, annotatedClasses);
            }
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        }
    }

    public List<Class<?>> getAnnotatedClasses(Class<? extends Annotation> annotatedClass) {
        return allAnnotatedClasses.getOrDefault(annotatedClass, Collections.emptyList());
    }
}
