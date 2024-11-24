package org.grapheco.pandadb.server.web.core.request;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

/**
 * @description: 被此注解标注会被自动扫描并存储到接口实例缓存中
 * @author tmf
 * @Date 2024-09-23
 */
@Retention(RetentionPolicy.RUNTIME)
@java.lang.annotation.Target(value={java.lang.annotation.ElementType.TYPE})
public @interface BaseRequest {
    /**
     * 请求uri，适配带'?' ,如/test?userName=grandpa
     * @return
     */
    String uri() ;

    /**
     * 请求方式
     * @return
     */
    BaseHttpType method() default BaseHttpType.GET;

    /**
     * 接口描述
     * @return
     */
    String description() default "";

    /**
     * 该接口是否记录操作日志
     * @return
     */
    boolean recordOperationLog() default true;
}
