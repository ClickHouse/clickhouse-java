package com.clickhouse.jdbc;

import org.testng.annotations.Test;

import java.sql.SQLException;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;

@Test(groups = {"unit"})
public class JdbcV2WrapperTest {

    private final JdbcV2Wrapper wrapper = new JdbcV2Wrapper() {
    };

    @Test
    public void testNullClass() throws SQLException {
        assertFalse(wrapper.isWrapperFor(null));
        SQLException e = expectThrows(SQLException.class, () -> wrapper.unwrap(null));
        assertEquals(e.getMessage(), "Cannot unwrap to null");
    }
}
