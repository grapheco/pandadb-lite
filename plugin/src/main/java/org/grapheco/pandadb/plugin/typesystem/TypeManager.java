package org.grapheco.pandadb.plugin.typesystem;

import org.grapheco.lynx.types.LynxType;

import java.util.HashMap;
import java.util.Map;

public class TypeManager {
    private final Map<LynxType, Class<? extends AnyType>> types = new HashMap<>();

    public void registerType(LynxType type, Class<? extends AnyType> clazz) {
        types.put(type, clazz);
    }

    public Class<? extends AnyType> getType(LynxType type) {
        return types.get(type);
    }

}
