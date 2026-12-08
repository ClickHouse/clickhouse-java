package com.clickhouse.jdbc;

import com.clickhouse.data.ClickHouseColumn;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.util.Properties;

import static org.testng.Assert.assertEquals;

@Test(groups = { "integration" })
public class PreparedStatementTest extends AbstractPreparedStatementTest {

    @Override
    protected void configureConnectionProperties(Properties properties) {
        properties.setProperty(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), "false");
    }

    @Override
    protected Class<? extends PreparedStatementImpl> expectedPreparedStatementClass() {
        return PreparedStatementImpl.class;
    }

    @Override
    protected String tablePrefix() {
        return "ps_legacy_";
    }

    @Test(dataProvider = "testReplaceQuestionMark_dataProvider")
    public void testReplaceQuestionMark(String sql, String result) {
        assertEquals(PreparedStatementImpl.replaceQuestionMarks(sql, "NULL"), result);
    }

    @DataProvider(name = "testReplaceQuestionMark_dataProvider")
    public static Object[][] testReplaceQuestionMark_dataProvider() {
        return new Object[][] {
                {"", ""},
                {"     ", "     "},
                {"SELECT * FROM t WHERE a = '?'", "SELECT * FROM t WHERE a = '?'"},
                {"SELECT `v2?` FROM t WHERE `v1?` = ?", "SELECT `v2?` FROM t WHERE `v1?` = NULL"},
                {"INSERT INTO \"t2?\" VALUES (?, ?, 'some_?', ?)", "INSERT INTO \"t2?\" VALUES (NULL, NULL, 'some_?', NULL)"}
        };
    }

    @Test
    public void testEncodingArray() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatementImpl stmt = (PreparedStatementImpl) conn.prepareStatement("SELECT ?")) {
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Int8)");
                    assertEquals(stmt.encodeArray(array1, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[1,2,3]");
                }
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    Object[] array2 = new Object[]{4, 5, 6};
                    Object[] array3 = new Object[]{array1, array2};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Array(Int8))");
                    assertEquals(stmt.encodeArray(array3, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[[1,2,3],[4,5,6]]");
                }
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    Object[] array2 = new Object[]{4, null, 6};
                    Object[] array3 = new Object[]{null, array1, array2};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Array(Int8))");
                    assertEquals(stmt.encodeArray(array3, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[[],[1,2,3],[4,NULL,6]]");
                }
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    Object[] array2 = new Object[]{4, null, 6};
                    Object[] array3 = new Object[]{null, array1, array2};
                    Object[] array4 = new Object[]{7, null, 9};
                    Object[] array5 = new Object[]{10, null, 12};
                    Object[] array6 = new Object[]{null, array4, array5};

                    Object[] array7 = new Object[]{null, array3, array6};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Array(Array(Int8)))");
                    assertEquals(stmt.encodeArray(array7, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[[],[[],[1,2,3],[4,NULL,6]],[[],[7,NULL,9],[10,NULL,12]]]");
                }
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    Object[] array2 = new Object[]{4, 5, 6};
                    Object[] array3 = new Object[]{array1, array2};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Tuple(Int8, Int8, Int8))");
                    assertEquals(stmt.encodeArray(array3, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[(1,2,3),(4,5,6)]");
                }
                {
                    Object[] array1 = new Object[]{1, 2, 3};
                    Object[] array2 = new Object[]{4, 5, 6};
                    Object[] array3 = new Object[]{null, array1, array2, new Object[0]};
                    Object[] array4 = new Object[]{7, 8, 9};
                    Object[] array5 = new Object[]{10, 11, 12};
                    Object[] array6 = new Object[]{null, array4, array5};

                    Object[] array7 = new Object[]{null, array3, array6, new Object[0]};
                    ClickHouseColumn col1 = ClickHouseColumn.of("v", "Array(Array(Tuple(Int8, Int8, Int8)))");
                    assertEquals(stmt.encodeArray(array7, col1.getArrayNestedLevel(), col1.getArrayBaseColumn().getDataType()),
                            "[[],[NULL,(1,2,3),(4,5,6),()],[NULL,(7,8,9),(10,11,12)],[]]");
                }
            }
        }
    }
}
