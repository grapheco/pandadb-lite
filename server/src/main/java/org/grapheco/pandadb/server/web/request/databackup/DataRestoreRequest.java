package org.grapheco.pandadb.server.web.request.databackup;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.FINISH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-18
 */
@BaseRequest(
        uri = "/dataBackup/restore",
        method = BaseHttpType.POST,
        description = "数据备份恢复"
)
public class DataRestoreRequest extends AbstractRequest<BaseKeyDTO, Void> {
    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 获取备份信息
        if(requestBodyData == null) return ResultData.fail("key不能为空");

        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, requestBodyData.getKey(), DataBackup.class);

        if(item == null){
            throw new ServiceException("备份不存在");
        }

        if(!DatabaseTaskStatusEnum.FINISH.getValue().equals(item.getStatus())){
            throw new ServiceException("只能恢复已完成的备份");
        }

        TaskResult result = dbService.restore(item.getBackupPath(), item.getBackupVersion());
        if(result.isSuccess()) return ResultData.success(null, "恢复成功");

        return ResultData.fail(result.getErrorMessage());
    }
}
