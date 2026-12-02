package com.clickhouse.benchmark.data;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import java.util.List;

/**
 * A row of a dataset made from {@code sample_dataset.sql} as a POJO: columns {@code col1} to {@code col10}
 * are Float64, {@code col11} to {@code col20} are String and {@code col21} to {@code col30} are Int64.
 * Client V2 finds the property of a column by the name of its getter and setter.
 */
public class SampleRow {

    private double col1;
    private double col2;
    private double col3;
    private double col4;
    private double col5;
    private double col6;
    private double col7;
    private double col8;
    private double col9;
    private double col10;
    private String col11;
    private String col12;
    private String col13;
    private String col14;
    private String col15;
    private String col16;
    private String col17;
    private String col18;
    private String col19;
    private String col20;
    private long col21;
    private long col22;
    private long col23;
    private long col24;
    private long col25;
    private long col26;
    private long col27;
    private long col28;
    private long col29;
    private long col30;

    /**
     * Checks that a table has the columns of this class, and only them. Without the check a benchmark with
     * another dataset would run and skip the columns that have no property here.
     *
     * @param schema schema of the table
     * @throws IllegalStateException when a column has no property in this class or another type
     */
    public static void check(TableSchema schema) {
        final List<ClickHouseColumn> columns = schema.getColumns();
        if (columns.size() != 30) {
            throw new IllegalStateException("SampleRow has 30 properties, the table has " + columns.size()
                    + " columns");
        }
        for (int i = 0; i < columns.size(); i++) {
            final ClickHouseColumn column = columns.get(i);
            final ClickHouseDataType expected = i < 10 ? ClickHouseDataType.Float64
                    : i < 20 ? ClickHouseDataType.String : ClickHouseDataType.Int64;
            if (!column.getColumnName().equals("col" + (i + 1)) || column.getDataType() != expected
                    || column.isNullable()) {
                throw new IllegalStateException("SampleRow has no property for column " + column.getColumnName()
                        + " " + column.getOriginalTypeName() + " at position " + (i + 1));
            }
        }
    }

    /**
     * Makes a row from the values of a row of the dataset, in the order of the columns:
     * 10 {@code Double}, 10 {@code String} and 10 {@code Long} values.
     *
     * @param values values of one row
     * @return new row
     */
    public static SampleRow of(List<Object> values) {
        if (values.size() != 30) {
            throw new IllegalStateException("SampleRow has 30 properties, the row has " + values.size()
                    + " values");
        }
        final SampleRow row = new SampleRow();
        row.col1 = (Double) values.get(0);
        row.col2 = (Double) values.get(1);
        row.col3 = (Double) values.get(2);
        row.col4 = (Double) values.get(3);
        row.col5 = (Double) values.get(4);
        row.col6 = (Double) values.get(5);
        row.col7 = (Double) values.get(6);
        row.col8 = (Double) values.get(7);
        row.col9 = (Double) values.get(8);
        row.col10 = (Double) values.get(9);
        row.col11 = (String) values.get(10);
        row.col12 = (String) values.get(11);
        row.col13 = (String) values.get(12);
        row.col14 = (String) values.get(13);
        row.col15 = (String) values.get(14);
        row.col16 = (String) values.get(15);
        row.col17 = (String) values.get(16);
        row.col18 = (String) values.get(17);
        row.col19 = (String) values.get(18);
        row.col20 = (String) values.get(19);
        row.col21 = (Long) values.get(20);
        row.col22 = (Long) values.get(21);
        row.col23 = (Long) values.get(22);
        row.col24 = (Long) values.get(23);
        row.col25 = (Long) values.get(24);
        row.col26 = (Long) values.get(25);
        row.col27 = (Long) values.get(26);
        row.col28 = (Long) values.get(27);
        row.col29 = (Long) values.get(28);
        row.col30 = (Long) values.get(29);
        return row;
    }

    /**
     * Tells if every property has a value: no text is null and no number is zero. The numbers of the dataset
     * are random, so a zero means that the client did not call the setter.
     *
     * @return true when every property has a value
     */
    public boolean everyPropertySet() {
        return col1 != 0 && col2 != 0 && col3 != 0 && col4 != 0 && col5 != 0 && col6 != 0 && col7 != 0 &&
                col8 != 0 && col9 != 0 && col10 != 0 && col11 != null && col12 != null && col13 != null &&
                col14 != null && col15 != null && col16 != null && col17 != null && col18 != null &&
                col19 != null && col20 != null && col21 != 0 && col22 != 0 && col23 != 0 && col24 != 0 &&
                col25 != 0 && col26 != 0 && col27 != 0 && col28 != 0 && col29 != 0 && col30 != 0;
    }

    public double getCol1() {
        return col1;
    }

    public void setCol1(double col1) {
        this.col1 = col1;
    }

    public double getCol2() {
        return col2;
    }

    public void setCol2(double col2) {
        this.col2 = col2;
    }

    public double getCol3() {
        return col3;
    }

    public void setCol3(double col3) {
        this.col3 = col3;
    }

    public double getCol4() {
        return col4;
    }

    public void setCol4(double col4) {
        this.col4 = col4;
    }

    public double getCol5() {
        return col5;
    }

    public void setCol5(double col5) {
        this.col5 = col5;
    }

    public double getCol6() {
        return col6;
    }

    public void setCol6(double col6) {
        this.col6 = col6;
    }

    public double getCol7() {
        return col7;
    }

    public void setCol7(double col7) {
        this.col7 = col7;
    }

    public double getCol8() {
        return col8;
    }

    public void setCol8(double col8) {
        this.col8 = col8;
    }

    public double getCol9() {
        return col9;
    }

    public void setCol9(double col9) {
        this.col9 = col9;
    }

    public double getCol10() {
        return col10;
    }

    public void setCol10(double col10) {
        this.col10 = col10;
    }

    public String getCol11() {
        return col11;
    }

    public void setCol11(String col11) {
        this.col11 = col11;
    }

    public String getCol12() {
        return col12;
    }

    public void setCol12(String col12) {
        this.col12 = col12;
    }

    public String getCol13() {
        return col13;
    }

    public void setCol13(String col13) {
        this.col13 = col13;
    }

    public String getCol14() {
        return col14;
    }

    public void setCol14(String col14) {
        this.col14 = col14;
    }

    public String getCol15() {
        return col15;
    }

    public void setCol15(String col15) {
        this.col15 = col15;
    }

    public String getCol16() {
        return col16;
    }

    public void setCol16(String col16) {
        this.col16 = col16;
    }

    public String getCol17() {
        return col17;
    }

    public void setCol17(String col17) {
        this.col17 = col17;
    }

    public String getCol18() {
        return col18;
    }

    public void setCol18(String col18) {
        this.col18 = col18;
    }

    public String getCol19() {
        return col19;
    }

    public void setCol19(String col19) {
        this.col19 = col19;
    }

    public String getCol20() {
        return col20;
    }

    public void setCol20(String col20) {
        this.col20 = col20;
    }

    public long getCol21() {
        return col21;
    }

    public void setCol21(long col21) {
        this.col21 = col21;
    }

    public long getCol22() {
        return col22;
    }

    public void setCol22(long col22) {
        this.col22 = col22;
    }

    public long getCol23() {
        return col23;
    }

    public void setCol23(long col23) {
        this.col23 = col23;
    }

    public long getCol24() {
        return col24;
    }

    public void setCol24(long col24) {
        this.col24 = col24;
    }

    public long getCol25() {
        return col25;
    }

    public void setCol25(long col25) {
        this.col25 = col25;
    }

    public long getCol26() {
        return col26;
    }

    public void setCol26(long col26) {
        this.col26 = col26;
    }

    public long getCol27() {
        return col27;
    }

    public void setCol27(long col27) {
        this.col27 = col27;
    }

    public long getCol28() {
        return col28;
    }

    public void setCol28(long col28) {
        this.col28 = col28;
    }

    public long getCol29() {
        return col29;
    }

    public void setCol29(long col29) {
        this.col29 = col29;
    }

    public long getCol30() {
        return col30;
    }

    public void setCol30(long col30) {
        this.col30 = col30;
    }
}
