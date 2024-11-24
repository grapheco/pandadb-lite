package org.grapheco.pandadb.server.web.model.databackup;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BasePage;

/**
 * @author tmf
 * @description:
 * @date 2024-10-21
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class DataBackupQuery extends BasePage {
    private String key;
}
