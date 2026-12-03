package com.cdcex.mariadb;

import com.cdcex.core.SourceConnector;
import com.cdcex.mysql.*;
public final class MariaDbProvider extends MysqlProvider {
    public MariaDbProvider(){super(MysqlTaskConfig.Dialect.MARIADB);}
    @Override protected SourceConnector sharedCapture(MysqlTaskConfig cfg,String groupId,java.util.List<String> tables){return new MariaDbSource(cfg,groupId,tables);}
    @Override protected SourceConnector capture(MysqlTaskConfig cfg,String taskId){return new MariaDbSource(cfg,taskId);}
}
