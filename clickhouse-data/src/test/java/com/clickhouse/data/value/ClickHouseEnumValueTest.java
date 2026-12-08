package com.clickhouse.data.value;

import org.testng.Assert;
import org.testng.annotations.Test;
import com.clickhouse.data.BaseClickHouseValueTest;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseEnum;

public class ClickHouseEnumValueTest extends BaseClickHouseValueTest {
    enum WithConstantBody {
        PLAIN,
        WITH_BODY {
            @Override
            public String toString() {
                return "with body";
            }
        },
        LAST
    }

    @Test(groups = { "unit" })
    public void testConstantWithClassBody() {
        // the class of WITH_BODY is an anonymous subclass of the enum class
        Assert.assertNotEquals(WithConstantBody.WITH_BODY.getClass(), WithConstantBody.class);
        ClickHouseEnum type = ClickHouseEnum.of(WithConstantBody.WITH_BODY.getClass());
        Assert.assertEquals(type.name(1), "WITH_BODY");
        Assert.assertEquals(type.name(2), "LAST");
        Assert.assertEquals(type.value("PLAIN"), 0);

        ClickHouseEnumValue v = ClickHouseEnumValue.of(WithConstantBody.WITH_BODY);
        Assert.assertEquals(v.getValue(), 1);
        Assert.assertEquals(v.asString(), "WITH_BODY");
    }

    @Test(groups = { "unit" })
    public void testCopy() {
        sameValue(ClickHouseEnumValue.ofNull(ClickHouseDataType.class),
                ClickHouseEnumValue.ofNull(ClickHouseDataType.class), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.String),
                ClickHouseEnumValue.of(ClickHouseDataType.String),
                3, 9, Object.class, ClickHouseDataType.class, Object.class, Object.class);
        ClickHouseEnumValue v = ClickHouseEnumValue.of(ClickHouseDataType.Array);
        sameValue(v, v.copy(), 3, 9, Object.class, ClickHouseDataType.class, Object.class, Object.class);
    }

    @Test(groups = { "unit" })
    public void testUpdate() {
        sameValue(ClickHouseEnumValue.ofNull(ClickHouseDataType.class),
                ClickHouseEnumValue.ofNull(ClickHouseDataType.class).update(ClickHouseDataType.Date32).set(true, 0), 3,
                9,
                Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Date32),
                ClickHouseEnumValue.ofNull(ClickHouseDataType.class).update(ClickHouseDataType.Date32), 3, 9,
                Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Date32),
                ClickHouseEnumValue.of(ClickHouseDataType.Array).update(ClickHouseDataType.Date32), 3, 9,
                Object.class,
                ClickHouseDataType.class, Object.class, Object.class);

        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update(false), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update(new boolean[] { false }), 3, 9,
                Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update('\0'), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update((byte) 0), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update((short) 0), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update(0), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update(0L), 3, 9, Object.class,
                ClickHouseDataType.class, Object.class, Object.class);
        sameValue(ClickHouseEnumValue.of(ClickHouseDataType.Bool),
                ClickHouseEnumValue.of(ClickHouseDataType.String).update("Bool"), 3, 9,
                Object.class, ClickHouseDataType.class, Object.class, Object.class);
    }
}
