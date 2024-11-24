package org.grapheco.pandadb.server.web.core.request;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@Getter
@AllArgsConstructor
public enum BaseHttpType {
    GET("GET"),
    PUT("PUT"),
    POST("POST"),
    DELETE("DELETE"),

    ;

    private final String value;
}
