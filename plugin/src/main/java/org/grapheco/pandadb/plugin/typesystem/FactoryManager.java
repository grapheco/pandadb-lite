package org.grapheco.pandadb.plugin.typesystem;

import org.grapheco.lynx.types.LynxType;

import java.util.HashMap;
import java.util.Map;

public class FactoryManager {

    private final Map<LynxType, TypeFactory<? extends AnyType>> factories = new HashMap<>();

    public void registerFactory(TypeFactory<? extends AnyType> factory) {
        factories.put(factory.getType(), factory);
    }

    public TypeFactory<? extends AnyType> getFactory(LynxType type) {
        return factories.get(type);
    }
}