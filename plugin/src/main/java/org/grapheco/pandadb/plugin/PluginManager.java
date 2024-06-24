package org.grapheco.pandadb.plugin;

import org.grapheco.pandadb.plugin.typesystem.ExtensionTypePlugin;
import org.grapheco.pandadb.plugin.typesystem.FactoryManager;
import org.grapheco.pandadb.plugin.typesystem.FunctionManager;
import org.grapheco.pandadb.plugin.typesystem.TypeManager;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

public class PluginManager {
    public final FactoryManager factoryManager;
    public final FunctionManager functionManager;
    public final TypeManager typeManager;

    private final String pluginsDir;

    private final List<Plugin> plugins = new ArrayList<>();

    public PluginManager(String path) {
        this.factoryManager = new FactoryManager();
        this.functionManager = new FunctionManager();
        this.typeManager = new TypeManager();
        this.pluginsDir = path;
        loadPlugins();
    }

    public void loadPlugin(Plugin plugin){
        if (plugin instanceof ExtensionTypePlugin) {
            ((ExtensionTypePlugin) plugin).set(factoryManager, functionManager, typeManager);
        }
        plugin.initialize();
        plugins.add(plugin);
    }

    private void loadPlugins() {
        File pluginDir = new File(this.pluginsDir);
        if (!pluginDir.exists() || !pluginDir.isDirectory()) {
            throw new IllegalArgumentException("Invalid plugin directory: " + "plugins");
        }

        File[] jarFiles = pluginDir.listFiles((dir, name) -> name.endsWith(".jar"));
        if (jarFiles == null) {
            return;
        }

        try {
            List<URL> jarUrls = new ArrayList<>();
            for (File jarFile : jarFiles) {
                jarUrls.add(jarFile.toURI().toURL());
            }

            URLClassLoader urlClassLoader = new URLClassLoader(jarUrls.toArray(new URL[0]), getClass().getClassLoader());

            ServiceLoader<Plugin> loader = ServiceLoader.load(Plugin.class, urlClassLoader);
            for (Plugin plugin : loader) {
                if (plugin instanceof ExtensionTypePlugin) {
                    ((ExtensionTypePlugin) plugin).set(factoryManager, functionManager, typeManager);
                }
                plugin.initialize();
                plugins.add(plugin);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public List<Plugin> getPlugins() {
        return plugins;
    }
}
