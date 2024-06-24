package org.grapheco.pandadb.plugin.typesystem;

import org.grapheco.lynx.types.LynxType;

public interface TypeFactory<T extends AnyType> {

    public LynxType getType();

    public T fromBytes(byte[] bytes);

    public T fromString(String string);
}
