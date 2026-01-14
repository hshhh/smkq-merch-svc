package com.cpit.batch.service.business.es.repository;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.entity.MerchSyncPartCheckpoint;
import org.apache.ibatis.annotations.Param;
import org.springframework.stereotype.Repository;

/**
* 商户同步任务分片Repository
* <p>MerchSyncPartCheckpointRepository
*
* @author lp.kang
* @date 2025/12/28
*/
@Repository
public interface MerchSyncPartCheckpointRepository extends BaseMapper<MerchSyncPartCheckpoint> {

    /**
     * 更新断点单调递增
     * @param taskId
     * @param partitionId
     * @param lastId
     * @return
     */
    int updateCheckpoint(@Param("taskId") Long taskId, @Param("partitionId") Integer partitionId, @Param("lastId") Long lastId);

    Long selectLastId(@Param("taskId") Long taskId, @Param("partitionId") Integer partitionId);
}
