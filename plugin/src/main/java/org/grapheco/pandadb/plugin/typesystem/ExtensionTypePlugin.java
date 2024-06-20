package org.grapheco.pandadb.plugin.typesystem;

import org.grapheco.lynx.types.LynxType;
import org.grapheco.pandadb.plugin.Plugin;

public abstract class ExtensionTypePlugin implements Plugin {

    private FactoryManager factoryManager = null;

    private FunctionManager functionManager = null;

    private TypeManager typeManager = null;

    public void set(FactoryManager factoryManager,
                    FunctionManager functionManager,
                    TypeManager typeManager) {
        this.factoryManager = factoryManager;
        this.functionManager = functionManager;
        this.typeManager = typeManager;
    }


    @Override
    public void initialize() {
        registerAll();
    }

    abstract public void registerAll();

    @SafeVarargs
    public final void registerFactory(TypeFactory<? extends AnyType>... factories){
        for (TypeFactory<? extends AnyType> factory : factories) {
            factoryManager.registerFactory(factory);
        }
    }

    public final void registerFunction(Class<? extends TypeFunctions> functions){
        functionManager.registerFunction(functions);
    }

    public final void registerType(LynxType type, Class<? extends AnyType> clazz){
        typeManager.registerType(type,clazz);
    }
}
