package com.cpit.batch.service.business.es.domain.dto;

import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Data
@NoArgsConstructor
public class MerchantFailDTO {

    // 失败记录主键
    private Long failId;

    /**
     * 需要写入的索引
     */
    private String indexName;

    private int attempts;

    private String errorMessage;

    private LocalDateTime lastUpdated;

    private LocalDateTime nextRetryTime;

    // 商户主键
    private Long merchId;

    // 商户号 可能筛选
    private String merchNo;

    // 商户名，中文分词，模糊查询，筛选
    private String merchNm;

    // mcc一类目名
    private String mccLev1CategoryNm;

    // mcc二类目名
    private String mccLev2CategoryNm;

    // 标签id数组，与、或、非筛选
    private List<String> tagIds;

    // 标签名数组，展示
    private List<String> tagNames;

    // 星级名
    private String starLevNm;

    // 机构名（简称 xx营业所）
    private String instNm;

    // 银行机构号
    private String instNo;

    // 邮务机构号
    private String instCode;

    // 区县分公司简称
    private String districtName;

    // 地市分公司简称
    private String cityName;

    // 省分公司简称
    private String provinceName;

    // MCC一级级类目代码
    private String mccLev1CategoryCd;

    // MCC二级类目代码，筛选
    private String mccLev2CategoryCd;

    // 机构祖先链数组 - 邮务机构号数组，聚合
    private List<String> ancestorChain;

    private Integer tagVersion;


    /**
     * 构建没有id的Map
     *
     * @return
     */
    public Map<String, Object> buildMapWithoutId() {
        Map<String, Object> mp = new HashMap<>();
        mp.put("merch_no", merchNo);
        mp.put("merch_nm", merchNm);
        mp.put("mcc_lev1_category_nm", StrUtil.blankToDefault(mccLev1CategoryNm, ""));
        mp.put("mcc_lev2_category_nm", StrUtil.blankToDefault(mccLev2CategoryNm, ""));
        mp.put("tag_ids", tagIds == null ? new ArrayList<String>() : tagIds);
        mp.put("tag_names", tagNames == null ? new ArrayList<String>() : tagNames);
        mp.put("star_lev_nm", StrUtil.blankToDefault(starLevNm, ""));
        mp.put("inst_nm", StrUtil.blankToDefault(instNm, ""));
        mp.put("inst_no", StrUtil.blankToDefault(instNo, ""));
        mp.put("inst_code", StrUtil.blankToDefault(instCode, ""));
        mp.put("district_name", StrUtil.blankToDefault(districtName, ""));
        mp.put("city_name", StrUtil.blankToDefault(cityName, ""));
        mp.put("province_name", StrUtil.blankToDefault(provinceName, ""));
        mp.put("mcc_lev1_category_cd", StrUtil.blankToDefault(mccLev1CategoryCd, ""));
        mp.put("mcc_lev2_category_cd", StrUtil.blankToDefault(mccLev2CategoryCd, ""));
        mp.put("ancestor_chain", ancestorChain == null ? new ArrayList<String>() : ancestorChain);
        mp.put("tag_version", tagVersion == null ? 1 : tagVersion);
        return mp;
    }
}
