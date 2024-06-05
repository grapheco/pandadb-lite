package org.grapheco.pandadb.plugin;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

public class PluginLoader {

  private final String pluginDir;

  // 默认插件目录
  public PluginLoader() {
    this.pluginDir = "plugins";
  }

  // 自定义插件目录
  public PluginLoader(String pluginDir) {
    this.pluginDir = pluginDir;
  }

  public List<Class<?>> loadPlugins() throws IOException, ClassNotFoundException {
    File pluginDir = new File(this.pluginDir);
    File[] jarFiles = pluginDir.listFiles((dir, name) -> name.endsWith(".jar"));
    if (jarFiles == null) {
      throw new IOException("Plugin directory not found or is empty.");
    }

    List<Class<?>> pluginClasses = new ArrayList<>();
    for (File jarFile : jarFiles) {
      URL jarUrl = jarFile.toURI().toURL();
      try (URLClassLoader classLoader = new URLClassLoader(new URL[]{jarUrl})) {
        List<String> classNames = getClassNamesFromJar(jarFile);
        for (String className : classNames) {
          Class<?> pluginClass = classLoader.loadClass(className);
          pluginClasses.add(pluginClass);
        }
      }
    }
    return pluginClasses;
  }

  private List<String> getClassNamesFromJar(File jarFile) throws IOException {
    List<String> classNames = new ArrayList<>();
    try (JarFile jar = new JarFile(jarFile)) {
      Enumeration<JarEntry> entries = jar.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        String entryName = entry.getName();
        if (entryName.endsWith(".class") && !entryName.contains("$")) {
          String className = entryName.replace('/', '.').substring(0, entryName.length() - 6);
          classNames.add(className);
        }
      }
    }
    return classNames;
  }
}

