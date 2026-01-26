package com.cpit.batch.service.business.es.handler;

import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;
import org.apache.ibatis.type.MappedJdbcTypes;
import org.apache.ibatis.type.MappedTypes;

import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * 自定义 TypeHandler
 * @author huangshihao
 */
@MappedTypes({List.class})
@MappedJdbcTypes(JdbcType.ARRAY)
public class PgTextArrayTypeHandler extends BaseTypeHandler<List<String>> {
    @Override
    public void setNonNullParameter(PreparedStatement ps, int i, List<String> parameter, JdbcType jdbcType) throws SQLException {
        Connection conn = ps.getConnection();
        Array array = conn.createArrayOf("text", parameter.toArray());
        ps.setArray(i, array);
    }

    @Override
    public List<String> getNullableResult(ResultSet rs, String columnName) throws SQLException {
        return extractList(rs.getArray(columnName));
    }

    @Override
    public List<String> getNullableResult(ResultSet rs, int columnIndex) throws SQLException {
        return extractList(rs.getArray(columnIndex));
    }

    @Override
    public List<String> getNullableResult(CallableStatement cs, int columnIndex) throws SQLException {
        return extractList(cs.getArray(columnIndex));
    }


    private List<String> extractList(Array array) throws SQLException {
        if (array == null) {
            return null;
        }
        Object arrayObj = array.getArray();
        if (arrayObj instanceof String[] strings) {
            return new ArrayList<>(Arrays.asList(strings));
        } else if (arrayObj instanceof Object[] objects) {
            List<String> result = new ArrayList<>(objects.length);
            for (Object object : objects) {
                result.add(object == null ? null : object.toString());
            }
            return result;
        }
        return new ArrayList<>();
    }


}
