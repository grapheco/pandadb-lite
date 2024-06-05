package org.grapheco.pandadb.plugin;


import org.grapheco.lynx.types.LynxValue;

public interface AnyType extends LynxValue {

    public byte[] serialize();
}
