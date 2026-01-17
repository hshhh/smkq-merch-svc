package com.cpit.batch.service.business.es.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cpit.batch.service.business.es.entity.MerchantShort;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * 商户数据访问层
 * @author huangshihao
 */
@Mapper
public interface MerchDataRepository extends BaseMapper<MerchantShort> {

    /**
     * 分页查询商户简单信息
     * @param partitions 分区间
     * @param index 索引
     * @param limit 每页数量
     * @param lastId 最后一个 id
     * @return 商户简单信息列表
     */
    List<MerchantShort> selectByPartitionAndPage(@Param("partitions") int partitions, @Param("index") int index,
                                                 @Param("limit") int limit, @Param("lastId") long lastId);

    /**
     * 查找单个商户简单信息
     * @param merchNo 商户号
     * @return 商户简单信息
     */
    MerchantShort selectMerchShort(@Param("merchNo") String merchNo);


    /**
     * 批量查询
     * @param merchNos 商户号列表
     * @return 商户简单信息列表
     */
    List<MerchantShort> selectMerchShortBatch(@Param("merchNos") List<String> merchNos);

}
