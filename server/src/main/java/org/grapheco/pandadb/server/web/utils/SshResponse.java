package org.grapheco.pandadb.server.web.utils;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class SshResponse {
    private String stdOutput;

    private String errMessage;

    private Integer code;
}
