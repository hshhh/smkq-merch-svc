package com.cpit.batch.service.business.es.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.entity.MerchSyncTask;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.springframework.stereotype.Repository;

/**
* 商户同步任务Repository
* <p>MerchSyncTaskRepository
*
* @author lp.kang
* @date 2025/12/28
*/
@Mapper
public interface MerchSyncTaskRepository extends BaseMapper<MerchSyncTask> {

    /**
     * 获取商户信息表的总数
     * @return
     */
    Long countMerchData();

    /**
     * 获取重试表的
     * @return
     */
    Long countRetry();


    Long queryRetryCount(@Param("indexName") String indexName, @Param("retryStatus") int retryStatus);

}
