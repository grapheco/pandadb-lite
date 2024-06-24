package org.grapheco.pandadb.plugin.typesystem;


import org.grapheco.lynx.types.LynxValue;

public interface AnyType extends LynxValue {

    byte[] serialize();

}
