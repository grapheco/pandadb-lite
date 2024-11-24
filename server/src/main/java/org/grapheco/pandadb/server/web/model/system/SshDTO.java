package org.grapheco.pandadb.server.web.model.system;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author tmf
 * @description:
 * @date 2024-10-11
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class SshDTO {
    private String userName;

    private String password;

    private String host;
}
