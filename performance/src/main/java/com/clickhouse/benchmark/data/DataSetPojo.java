package com.clickhouse.benchmark.data;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The POJO class of a table, made at run time with ASM: a public class with a no-argument constructor and,
 * for each column, a private field, a getter and a setter. Benchmarks that read or insert POJOs with client V2
 * use it, so that no class has to be written for a dataset.
 *
 * <pre>{@code
 * TableSchema schema = client.getTableSchema(table);
 * DataSetPojo pojo = DataSetPojo.of(schema);
 * client.register(pojo.type(), schema);
 * List<?> rows = client.queryAll("SELECT * FROM " + table, pojo.type(), schema);
 * pojo.checkFilled(rows);
 * }</pre>
 *
 * <p>The name of a getter is {@code get} and the name of the column with its first letter in upper case; a
 * setter has {@code set}. The default strategy of the client finds them by these names. Tables with the same
 * column names and types get the same class.</p>
 */
public final class DataSetPojo {

    private static final Map<String, DataSetPojo> CLASSES = new ConcurrentHashMap<>();

    private static final AtomicInteger COUNTER = new AtomicInteger();

    private final Class<?> type;
    private final String[] columns;
    private final MethodHandle[] getters;

    private DataSetPojo(Class<?> type, String[] columns, Class<?>[] propertyTypes) throws ReflectiveOperationException {
        this.type = type;
        this.columns = columns;
        final MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        this.getters = new MethodHandle[columns.length];
        for (int i = 0; i < columns.length; i++) {
            getters[i] = lookup.findVirtual(type, "get" + capitalize(columns[i]),
                    MethodType.methodType(propertyTypes[i]));
        }
    }

    /**
     * Returns the POJO class of a table. Makes the class at the first call for these columns.
     *
     * @param schema schema of the table
     * @return POJO class of the table
     * @throws IllegalArgumentException when a column has a name or a type that this class cannot make a property for
     */
    public static DataSetPojo of(TableSchema schema) {
        final List<ClickHouseColumn> schemaColumns = schema.getColumns();
        final StringBuilder key = new StringBuilder();
        for (ClickHouseColumn column : schemaColumns) {
            key.append(column.getColumnName()).append(' ').append(column.getOriginalTypeName()).append('\n');
        }
        return CLASSES.computeIfAbsent(key.toString(), k -> make(schemaColumns));
    }

    /**
     * Returns the generated class. Give it to {@code Client.register} and to {@code Client.queryAll}.
     *
     * @return generated class
     */
    public Class<?> type() {
        return type;
    }

    /**
     * Returns the Java type of the property of a column: a primitive type for a number that is not nullable.
     *
     * @param column column of a table
     * @return type of the property
     * @throws IllegalArgumentException when this class has no property type for the type of the column
     */
    public static Class<?> propertyTypeOf(ClickHouseColumn column) {
        final Class<?> propertyType;
        switch (column.getDataType()) {
            case Bool: propertyType = boolean.class; break;
            case Int8: propertyType = byte.class; break;
            case Int16:
            case UInt8: propertyType = short.class; break;
            case Int32:
            case UInt16: propertyType = int.class; break;
            case Int64:
            case UInt32: propertyType = long.class; break;
            case UInt64: propertyType = BigInteger.class; break;
            case Float32: propertyType = float.class; break;
            case Float64: propertyType = double.class; break;
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256: propertyType = BigDecimal.class; break;
            case String:
            case FixedString: propertyType = String.class; break;
            case UUID: propertyType = UUID.class; break;
            case Date:
            case Date32: propertyType = LocalDate.class; break;
            case DateTime:
            case DateTime32:
            case DateTime64: propertyType = ZonedDateTime.class; break;
            default:
                throw new IllegalArgumentException("DataSetPojo has no property type for column "
                        + column.getColumnName() + " " + column.getOriginalTypeName());
        }
        return column.isNullable() ? boxed(propertyType) : propertyType;
    }

    /**
     * Proves that a read has set every property: for each property, one of the rows has a value that is not
     * {@code null}, not zero and not {@code false}. The client only logs a column that has no setter, so
     * without this proof a benchmark could read less than it says.
     *
     * @param rows objects of the generated class that the client has filled; more than a few, because a column
     *             can have a zero in one row
     * @throws IllegalStateException when there is no row, or when a property has no value in any row
     */
    public void checkFilled(List<?> rows) {
        if (rows.isEmpty()) {
            throw new IllegalStateException("No rows to check");
        }
        try {
            for (int i = 0; i < columns.length; i++) {
                boolean hasValue = false;
                for (int r = 0; r < rows.size() && !hasValue; r++) {
                    final Object value = getters[i].invoke(rows.get(r));
                    hasValue = value != null && !Boolean.FALSE.equals(value)
                            && !(value instanceof Number && ((Number) value).doubleValue() == 0);
                }
                if (!hasValue) {
                    throw new IllegalStateException("The property of column " + columns[i] + " has no value in "
                            + rows.size() + " rows: the client did not call its setter");
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Cannot read a row of " + type.getName(), e);
        }
    }

    private static DataSetPojo make(List<ClickHouseColumn> schemaColumns) {
        final String[] columns = new String[schemaColumns.size()];
        final Class<?>[] propertyTypes = new Class<?>[columns.length];
        final Set<String> properties = new HashSet<>();
        for (int i = 0; i < columns.length; i++) {
            final ClickHouseColumn column = schemaColumns.get(i);
            columns[i] = column.getColumnName();
            propertyTypes[i] = propertyTypeOf(column);
            // The client compares the names without "_" and without the case of the letters.
            final String property = columns[i].replace("_", "").toLowerCase(Locale.ROOT);
            if (!columns[i].matches("[A-Za-z][A-Za-z0-9_]*") || property.equals("class") || !properties.add(property)) {
                throw new IllegalArgumentException("DataSetPojo cannot make a property for column " + columns[i]);
            }
        }
        final String name = DataSetPojo.class.getPackage().getName() + ".GeneratedRow" + COUNTER.incrementAndGet();
        final byte[] code = generate(name.replace('.', '/'), columns, propertyTypes);
        try {
            return new DataSetPojo(new Loader(DataSetPojo.class.getClassLoader()).define(name, code), columns,
                    propertyTypes);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot make the class " + name, e);
        }
    }

    private static byte[] generate(String internalName, String[] columns, Class<?>[] propertyTypes) {
        final ClassWriter writer = new ClassWriter(ClassWriter.COMPUTE_MAXS);
        writer.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, internalName, null, "java/lang/Object",
                null);

        final MethodVisitor init = writer.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
        init.visitCode();
        init.visitVarInsn(Opcodes.ALOAD, 0);
        init.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/Object", "<init>", "()V", false);
        init.visitInsn(Opcodes.RETURN);
        init.visitMaxs(0, 0);
        init.visitEnd();

        for (int i = 0; i < columns.length; i++) {
            final String field = columns[i];
            final Type propertyType = Type.getType(propertyTypes[i]);
            writer.visitField(Opcodes.ACC_PRIVATE, field, propertyType.getDescriptor(), null, null).visitEnd();

            final MethodVisitor getter = writer.visitMethod(Opcodes.ACC_PUBLIC, "get" + capitalize(field),
                    Type.getMethodDescriptor(propertyType), null, null);
            getter.visitCode();
            getter.visitVarInsn(Opcodes.ALOAD, 0);
            getter.visitFieldInsn(Opcodes.GETFIELD, internalName, field, propertyType.getDescriptor());
            getter.visitInsn(propertyType.getOpcode(Opcodes.IRETURN));
            getter.visitMaxs(0, 0);
            getter.visitEnd();

            final MethodVisitor setter = writer.visitMethod(Opcodes.ACC_PUBLIC, "set" + capitalize(field),
                    Type.getMethodDescriptor(Type.VOID_TYPE, propertyType), null, null);
            setter.visitCode();
            setter.visitVarInsn(Opcodes.ALOAD, 0);
            setter.visitVarInsn(propertyType.getOpcode(Opcodes.ILOAD), 1);
            setter.visitFieldInsn(Opcodes.PUTFIELD, internalName, field, propertyType.getDescriptor());
            setter.visitInsn(Opcodes.RETURN);
            setter.visitMaxs(0, 0);
            setter.visitEnd();
        }
        writer.visitEnd();
        return writer.toByteArray();
    }

    private static Class<?> boxed(Class<?> type) {
        if (!type.isPrimitive()) {
            return type;
        }
        return MethodType.methodType(type).wrap().returnType();
    }

    private static String capitalize(String name) {
        return Character.toUpperCase(name.charAt(0)) + name.substring(1);
    }

    private static final class Loader extends ClassLoader {
        Loader(ClassLoader parent) {
            super(parent);
        }

        Class<?> define(String name, byte[] code) {
            return defineClass(name, code, 0, code.length);
        }
    }
}
