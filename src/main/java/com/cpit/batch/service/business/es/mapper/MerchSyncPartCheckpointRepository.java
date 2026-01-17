package com.cpit.batch.service.business.es.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.entity.MerchSyncPartCheckpoint;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.springframework.stereotype.Repository;

/**
 * 断点分区数据访问层
 * @author huangshihao
 */
@Mapper
public interface MerchSyncPartCheckpointRepository extends BaseMapper<MerchSyncPartCheckpoint> {

    /**
     * 更新断点单调递增
     * @param taskId
     * @param partitionId
     * @param lastId
     * @return
     */
    int updateCheckpoint(@Param("taskId") Long taskId, @Param("partitionId") Integer partitionId, @Param("lastId") Long lastId);

    /**
     * 获取断点
     * @param taskId
     * @param partitionId
     * @return
     */
    Long selectLastId(@Param("taskId") Long taskId, @Param("partitionId") Integer partitionId);
}
