package org.grapheco.pandadb.server.web.request.databackup;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-11-21
 */
@BaseRequest(
        uri = "/dataBackup/progress",
        method = BaseHttpType.POST,
        description = "获取备份进度"
)
public class GetProgressRequest extends AbstractRequest<BaseKeyDTO, DataBackup> {
    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<DataBackup> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String key = requestBodyData.getKey();
        if(StrUtil.isBlank(key)){
            throw new ServiceException("Key不能为空");
        }

        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, key, DataBackup.class);

        if(item == null) {
            return ResultData.fail("备份任务不存在");
        }

        return ResultData.success(item);
    }
}
