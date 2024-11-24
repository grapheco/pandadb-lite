package org.grapheco.pandadb.server.web.request;

import cn.hutool.system.oshi.CpuInfo;
import cn.hutool.system.oshi.OshiUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.request.BasePage;
import org.grapheco.pandadb.server.web.core.request.BaseRequest;
import org.grapheco.pandadb.server.web.core.request.ResultData;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.request.BasePage;
import org.grapheco.pandadb.server.web.core.request.BaseRequest;
import org.grapheco.pandadb.server.web.core.request.ResultData;
import org.grapheco.pandadb.facade.SystemFacade;
import org.rocksdb.BackupInfo;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.request.BasePage;
import org.grapheco.pandadb.server.web.core.request.BaseRequest;
import org.grapheco.pandadb.server.web.core.request.ResultData;
import scala.Tuple2;
import scala.Tuple3;
import scala.collection.Iterator;
import scala.collection.mutable.MutableList;

import java.io.File;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.DEFAULT_DATA_BACKUP_SAVE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-09-30
 */
@BaseRequest(
        uri = "/test",
        recordOperationLog = false
)
public class TestRequest extends AbstractRequest<Void, Void> {
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
//        File folder = new File(DEFAULT_DATA_BACKUP_SAVE_PATH);
//        if (!folder.exists()) {
//            folder.mkdirs();
//        }
//        SystemFacade.backup("default", DEFAULT_DATA_BACKUP_SAVE_PATH, 3);
//
//        Iterator<Tuple2<String, scala.collection.Iterable<Tuple3<BackupInfo, String, String>>>> iterator = SystemFacade.listBackups("defaut", DEFAULT_DATA_BACKUP_SAVE_PATH).iterator();
//
//        if (iterator.hasNext()) {
//            Tuple2<String, scala.collection.Iterable<Tuple3<BackupInfo, String, String>>> next = iterator.next();
//            String s = next._1();
//            System.out.println("version" + s);
//            SystemFacade.restore("default", DEFAULT_DATA_BACKUP_SAVE_PATH, s);
//        }

        return ResultData.success();
    }

    public static void main(String[] args) {
        CpuInfo cpuInfo = OshiUtil.getCpuInfo();

        String usedPercent = String.format("%.2f", 100.0 - cpuInfo.getFree());

        System.out.println(usedPercent);
    }

}
