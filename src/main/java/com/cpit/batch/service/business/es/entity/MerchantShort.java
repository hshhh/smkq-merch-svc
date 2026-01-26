package com.cpit.batch.service.business.es.entity;

import cn.hutool.core.util.StrUtil;

import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableName;
import com.cpit.batch.service.business.es.handler.PgTextArrayTypeHandler;
import lombok.Data;


import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Data
@TableName(value = "merchant_info", autoResultMap = true)
public class MerchantShort {

    private Long id;

    // 商户号 可能筛选
    private String merchNo;

    // 商户名，中文分词，模糊查询，筛选
    private String merchNm;

    // MCC 一类目名
    private String mccLev1CategoryNm;

    // MCC 二类目名
    private String mccLev2CategoryNm;

    // 标签id数组，与、或、非筛选
    @TableField(typeHandler = PgTextArrayTypeHandler.class)
    private List<String> tagIds;

    // 标签名数组，展示
    @TableField(typeHandler = PgTextArrayTypeHandler.class)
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

    // MCC 一级级类目代码
    private String mccLev1CategoryCd;

    // MCC 二级类目代码，筛选条件
    private String mccLev2CategoryCd;

    // 机构祖先链数组 - 邮务机构号数组，
    @TableField(typeHandler = PgTextArrayTypeHandler.class)
    private List<String> ancestorChain;

    private Integer tagVersion;


    /**
     * 构建Map
     *
     * @return
     */
    public Map<String, Object> buildMapWithoutId() {
        Map<String, Object> mp = new HashMap<>();
        mp.put("id", id);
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
