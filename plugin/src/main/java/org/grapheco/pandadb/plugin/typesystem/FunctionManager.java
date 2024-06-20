package org.grapheco.pandadb.plugin.typesystem;

import java.util.ArrayList;
import java.util.List;

public class FunctionManager {
    private final List<Class<? extends TypeFunctions>> functions = new ArrayList<>();

    public void registerFunction(Class<? extends TypeFunctions> function) {
        functions.add(function);
    }

    public List<Class<? extends TypeFunctions>> getFunctions() {
        return functions;
    }
}
