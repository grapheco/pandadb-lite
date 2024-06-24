package org.grapheco.pandadb.plugin.typesystem;

import org.grapheco.lynx.types.LynxType;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class TypeManager {
    private final HashMap<LynxType, Class<? extends AnyType>> types = new HashMap<>();

    public Set<LynxType> allTypes() {
        Set<LynxType> keys = types.keySet();
        return keys;
    }

    public void registerType(LynxType type, Class<? extends AnyType> clazz) {
        types.put(type, clazz);
    }

    public Class<? extends AnyType> getType(LynxType type) {
        return types.get(type);
    }

}
