package org.grapheco.pandadb.server.web.core.task;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@Retention(RetentionPolicy.RUNTIME)
@java.lang.annotation.Target(value={java.lang.annotation.ElementType.TYPE})
public @interface BaseTask {
    String value();
}
