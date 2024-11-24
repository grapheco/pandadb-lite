package org.grapheco.pandadb.server.web.request.databackup;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-10-17
 */
@BaseRequest(
        uri = "/dataBackup/stop",
        method = BaseHttpType.POST,
        description = "中止正在进行的手动数据备份"
)
public class StopDataBackupRequest extends AbstractRequest<BaseKeyDTO, Void> {
    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String key = requestBodyData.getKey();
        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, key, DataBackup.class);

        if(item == null){
            throw new ServiceException("备份任务不存在");
        }

        if(!DatabaseTaskStatusEnum.RUNNING.getValue().equals(item.getStatus())){
            throw new ServiceException("任务不处于进行中无法暂停");
        }

        // 关闭正在执行的定时任务
        QuartzUtil.deleteJob(key);

        //TODO 调用暂停备份接口
        if(DataTaskTypeEnum.FULL.getType().equals(item.getType())){
            //dbService.stopFullBackup();
        }
        else if(DataTaskTypeEnum.INCREMENTAL.getType().equals(item.getType())){
            //dbService.stopIncrementalBackup();
        }

        // 修改状态
        item.setStatus(DatabaseTaskStatusEnum.STOP.getValue());
        dbService.save(DATA_BACKUP_CATALOG, key, item);

        return ResultData.success();
    }
}
