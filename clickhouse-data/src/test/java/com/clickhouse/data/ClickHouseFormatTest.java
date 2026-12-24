package com.clickhouse.data;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ClickHouseFormatTest {

    @Test(groups = { "unit" })
    public void testFromStringNullAndEmpty() {
        Assert.assertNull(ClickHouseFormat.fromString(null));
        Assert.assertNull(ClickHouseFormat.fromString(""));
        Assert.assertNull(ClickHouseFormat.fromString("   "));
    }

    @Test(groups = { "unit" })
    public void testFromStringValid() {
        Assert.assertEquals(ClickHouseFormat.fromString("CSV"), ClickHouseFormat.CSV);
        Assert.assertEquals(ClickHouseFormat.fromString("csv"), ClickHouseFormat.CSV);
        Assert.assertEquals(ClickHouseFormat.fromString("  jsoneachrow  "), ClickHouseFormat.JSONEachRow);
        Assert.assertEquals(ClickHouseFormat.fromString("RowBinaryWithNamesAndTypes"), ClickHouseFormat.RowBinaryWithNamesAndTypes);
        Assert.assertEquals(ClickHouseFormat.fromString("rowbinarywithnamesandtypes"), ClickHouseFormat.RowBinaryWithNamesAndTypes);
    }

    @Test(groups = { "unit" })
    public void testFromStringInvalid() {
        Assert.expectThrows(IllegalArgumentException.class, () -> ClickHouseFormat.fromString("invalid_format_name_123"));
    }

    @Test(groups = { "unit" })
    public void testHashIsTextOutputOnly() {
        ClickHouseFormat hash = ClickHouseFormat.fromString("hash");
        Assert.assertSame(hash, ClickHouseFormat.Hash);
        Assert.assertTrue(hash.supportsOutput());
        Assert.assertFalse(hash.supportsInput());
        Assert.assertTrue(hash.isText());
        Assert.assertFalse(hash.hasHeader());
    }

    @Test(groups = { "unit" })
    public void testFromServerFormatName() {
        Assert.assertNull(ClickHouseFormat.fromServerFormatName(null));
        Assert.assertNull(ClickHouseFormat.fromServerFormatName(""));
        Assert.assertNull(ClickHouseFormat.fromServerFormatName("   "));
        Assert.assertSame(ClickHouseFormat.fromServerFormatName("RowBinaryWithNamesAndTypes"),
                ClickHouseFormat.RowBinaryWithNamesAndTypes);
        Assert.assertSame(ClickHouseFormat.fromServerFormatName("  jsoneachrow "), ClickHouseFormat.JSONEachRow);
        Assert.assertSame(ClickHouseFormat.fromServerFormatName("Hash"), ClickHouseFormat.Hash);
        Assert.assertSame(ClickHouseFormat.fromServerFormatName("SomeFutureFormat"), ClickHouseFormat.Unknown);
        // user supplied names stay strict
        Assert.expectThrows(IllegalArgumentException.class, () -> ClickHouseFormat.fromString("SomeFutureFormat"));
    }
}
