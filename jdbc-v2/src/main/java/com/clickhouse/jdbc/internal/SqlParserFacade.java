package com.clickhouse.jdbc.internal;

import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseUtils;
import com.clickhouse.jdbc.DriverProperties;
import com.clickhouse.jdbc.internal.parser.antlr4.ClickHouseLexer;
import com.clickhouse.jdbc.internal.parser.antlr4.ClickHouseParser;
import com.clickhouse.jdbc.internal.parser.antlr4.ClickHouseParserBaseListener;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlParser;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlStatement;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlUtils;
import com.clickhouse.jdbc.internal.parser.javacc.JdbcParseHandler;
import com.clickhouse.jdbc.internal.parser.javacc.StatementType;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.tree.ErrorNode;
import org.antlr.v4.runtime.tree.IterativeParseTreeWalker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public abstract class SqlParserFacade {

    private static final Logger LOG = LoggerFactory.getLogger(SqlParserFacade.class);

    public abstract ParsedStatement parsedStatement(String sql);

    public abstract ParsedPreparedStatement parsePreparedStatement(String sql);

    private static class JavaCCParser extends SqlParserFacade {

        private final boolean processUseRolesExpr;

        public JavaCCParser(boolean saveRoles) {
            this.processUseRolesExpr = saveRoles;
        }

        @Override
        public ParsedStatement parsedStatement(String sql) {
            ParsedStatement stmt = new ParsedStatement();
            ClickHouseSqlStatement parsedStmt = parse(sql);
            if (parsedStmt.getStatementType() == StatementType.USE) {
                stmt.setUseDatabase(parsedStmt.getDatabase());
            }

            if (processUseRolesExpr) {
                List<String> roles = processRoles(parsedStmt.getSettings());
                if (roles != null) {
                    stmt.setRoles(roles);
                }
            }

            stmt.setInsert(parsedStmt.getStatementType() == StatementType.INSERT);
            stmt.setHasErrors(parsedStmt.getStatementType() == StatementType.UNKNOWN);
            stmt.setHasResultSet(isStmtWithResultSet(parsedStmt));
            return stmt;
        }

        private boolean isStmtWithResultSet(ClickHouseSqlStatement parsedStmt) {
            switch (parsedStmt.getStatementType()) {
                case SELECT:
                case SHOW:
                case EXPLAIN:
                case DESCRIBE:
                case EXISTS:
                case CHECK:
                case UNKNOWN:
                    return true;
                default:
                    return false;
            }
        }

        @Override
        public ParsedPreparedStatement parsePreparedStatement(String sql) {
            ParsedPreparedStatement stmt = new ParsedPreparedStatement();
            ClickHouseSqlStatement parsedStmt = parse(sql);
            if (parsedStmt.getStatementType() == StatementType.USE) {
                stmt.setUseDatabase(parsedStmt.getDatabase());
            }
            stmt.setInsert(parsedStmt.getStatementType() == StatementType.INSERT);
            stmt.setHasErrors(parsedStmt.getStatementType() == StatementType.UNKNOWN);
            stmt.setHasResultSet(isStmtWithResultSet(parsedStmt));
            String tableName = parsedStmt.getTable();
            if (parsedStmt.getDatabase() != null && parsedStmt.getTable() != null) {
                tableName = String.format("%s.%s", parsedStmt.getDatabase(), parsedStmt.getTable());
            }
            stmt.setTable(tableName);
            stmt.setTableIdentifier(parsedStmt.getTableIdentifier());
            stmt.setInsertWithSelect(parsedStmt.containsKeyword("SELECT") && (parsedStmt.getStatementType() == StatementType.INSERT));
            stmt.setAssignValuesGroups(parsedStmt.getValueGroups());

            // Extract the INSERT column list from the ColumnsStart/ColumnsEnd positions recorded by the
            // grammar, so the RowBinary writer knows which columns the statement addresses and in what
            // order. Without this, the writer falls back to the full table schema and values end up in
            // the wrong columns when the INSERT lists columns in a different order or omits some.
            if (parsedStmt.getStatementType() == StatementType.INSERT) {
                String[] insertColumns = extractInsertColumns(parsedStmt);
                if (insertColumns != null) {
                    stmt.setInsertColumns(insertColumns);
                }
            }

            Integer startIndex = parsedStmt.getPositions().get(ClickHouseSqlStatement.KEYWORD_VALUES_START);
            Integer endIndexValue = parsedStmt.getPositions().get(ClickHouseSqlStatement.KEYWORD_VALUES_END);
            if (startIndex != null && endIndexValue != null) {
                int endIndex = endIndexValue;
                stmt.setAssignValuesListStartPosition(startIndex);
                stmt.setAssignValuesListStopPosition(endIndex);
                String query = parsedStmt.getSQL();
                for (int i = startIndex + 1; i < endIndex; i++) {
                    char ch = query.charAt(i);
                    if (ch != '?' && ch != ',' && !Character.isWhitespace(ch)) {
                        stmt.setUseFunction(true);
                        break;
                    }
                }
            }

            if (processUseRolesExpr) {
                List<String> roles = processRoles(parsedStmt.getSettings());
                if (roles != null) {
                    stmt.setRoles(roles);
                }
            }

            stmt.setUseFunction(stmt.isUseFunction() || parsedStmt.isFuncUsed());
            parseParameters(sql, stmt);
            discardValuesListPositionsNotMatchingOriginalSql(sql, stmt);
            return stmt;
        }

        /**
         * The token manager records keyword positions as offsets into the SQL it rebuilds from the token stream, which
         * is not always identical to the SQL it was given: semicolons are dropped and JDBC escape sequences are
         * rewritten. Consumers of the values list positions slice the original SQL, so when the two have drifted apart
         * the positions address the wrong characters or point past the end of the string. Discard them in that case to
         * let the generic parameter substitution path handle the statement.
         */
        private void discardValuesListPositionsNotMatchingOriginalSql(String sql, ParsedPreparedStatement stmt) {
            int startPosition = stmt.getAssignValuesListStartPosition();
            int stopPosition = stmt.getAssignValuesListStopPosition();
            if (startPosition < 0 || stopPosition < 0) {
                return;
            }

            boolean matches = stopPosition > startPosition && stopPosition < sql.length()
                    && sql.charAt(startPosition) == '(' && closesParenthesizedGroup(sql, startPosition, stopPosition);
            if (matches) {
                int[] paramPositions = stmt.getParamPositions();
                for (int i = 0; i < stmt.getArgCount(); i++) {
                    if (paramPositions[i] < startPosition || paramPositions[i] > stopPosition) {
                        matches = false;
                        break;
                    }
                }
            }

            if (!matches) {
                LOG.debug("Values list positions [{}, {}] do not match the original SQL", startPosition, stopPosition);
                stmt.setAssignValuesListStartPosition(-1);
                stmt.setAssignValuesListStopPosition(-1);
            }
        }

        /**
         * Tells whether the parenthesis opened at {@code startPosition} is closed exactly at {@code stopPosition},
         * ignoring parentheses inside quoted text and inside comments. The comment forms recognized here are the ones
         * the token manager treats as comments as well: {@code --}, {@code //}, {@code #} (thus also {@code #!}) up to
         * the end of the line, and nestable {@code /* ... *}{@code /} blocks.
         */
        private boolean closesParenthesizedGroup(String sql, int startPosition, int stopPosition) {
            int len = sql.length();
            int depth = 0;
            int i = startPosition;
            try {
                while (i <= stopPosition) {
                    char ch = sql.charAt(i);
                    int afterSkipped; // index right after quoted text or a comment, -1 when neither starts here
                    if (ClickHouseUtils.isQuote(ch)) {
                        afterSkipped = ClickHouseUtils.skipQuotedString(sql, i, len, ch);
                    } else if (ch == '#' || (i + 1 < len && sql.charAt(i + 1) == ch && (ch == '-' || ch == '/'))) {
                        // search from the last character of the comment opener: it is never a line separator, and
                        // skipSingleLineComment() only reports one found strictly after the index it is given
                        afterSkipped = ClickHouseUtils.skipSingleLineComment(sql, ch == '#' ? i : i + 1, len);
                    } else if (ch == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                        afterSkipped = ClickHouseUtils.skipMultiLineComment(sql, i + 2, len);
                    } else {
                        afterSkipped = -1;
                    }

                    if (afterSkipped < 0) {
                        if (ch == '(') {
                            depth++;
                        } else if (ch == ')' && --depth == 0) {
                            return i == stopPosition;
                        }
                        i++;
                    } else {
                        if (afterSkipped - 1 > stopPosition) { // quoted text or comment reaching past the values list
                            return false;
                        }
                        i = afterSkipped;
                    }
                }
            } catch (IllegalArgumentException e) { // unterminated quoted text or comment
                return false;
            }
            return false;
        }

        private List<String> processRoles(Map<String, String> settings) {
            String rolesCount = settings.get("_ROLES_COUNT");
            if (rolesCount != null) {
                int rolesCountInt = Integer.parseInt(rolesCount);
                ArrayList<String> roles = new ArrayList<>(rolesCountInt);
                boolean resetRoles = false;
                for (int i = 0; i < rolesCountInt; i++) {
                    String role = settings.get("_ROLE_" + i);
                    if (role.equalsIgnoreCase("NONE")) {
                        resetRoles = true;
                    }
                    roles.add(settings.get("_ROLE_" + i));
                }
                if (resetRoles) {
                    roles.clear();
                }
                return roles;
            }
            return null; // no roles present
        }


        /**
         * Extracts the column names from the INSERT column list recorded by the grammar between
         * {@code ColumnsStart} and {@code ColumnsEnd}. Each identifier is unescaped so that
         * backtick-quoted or double-quoted names match the plain names in the table schema.
         * Nested identifiers ({@code `directory`.`id`}) are rejoined with {@code '.'}, mirroring
         * the ANTLR4 parser behavior.
         *
         * @return the column names in statement order, or {@code null} when there is no column list
         */
        private static String[] extractInsertColumns(ClickHouseSqlStatement parsedStmt) {
            Integer colStart = parsedStmt.getPositions().get(ClickHouseSqlStatement.KEYWORD_TABLE_COLUMNS_START);
            Integer colEnd = parsedStmt.getPositions().get(ClickHouseSqlStatement.KEYWORD_TABLE_COLUMNS_END);
            if (colStart == null || colEnd == null) {
                return null;
            }

            // The content between the parentheses, e.g. "a, `b c`, `dir`.`id`"
            String content = parsedStmt.getContentBetweenKeywords(
                    ClickHouseSqlStatement.KEYWORD_TABLE_COLUMNS_START,
                    ClickHouseSqlStatement.KEYWORD_TABLE_COLUMNS_END, 1);
            if (content.isEmpty()) {
                return null;
            }

            // Tokenize by commas, respecting quoted identifiers. The rebuilt SQL may contain
            // comments (-- ... or /* ... */) because the JavaCC token manager appends them to the
            // builder, so the loop must skip them. Dollar signs are part of identifiers in
            // ClickHouse (the server accepts e.g. col$1), matching skipIdentifier() in this class.
            List<String> columns = new ArrayList<>();
            int len = content.length();
            int[] pos = {0};
            while (pos[0] < len) {
                char ch = content.charAt(pos[0]);

                // Skip whitespace and commas between identifiers
                if (ch == ',' || Character.isWhitespace(ch)) {
                    pos[0]++;
                    continue;
                }

                // Skip comments: --, //, #, /* ... */
                if (isCommentStart(content, pos[0], len)) {
                    pos[0] = skipComment(content, pos[0], len);
                    continue;
                }

                // Collect one possibly-nested identifier (components separated by '.')
                String column = readIdentifier(content, pos, len);
                if (!column.isEmpty()) {
                    columns.add(column);
                }
            }

            return columns.isEmpty() ? null : columns.toArray(new String[0]);
        }

        private static boolean isCommentStart(String content, int i, int len) {
            if (i >= len) {
                return false;
            }
            char ch = content.charAt(i);
            if (ch == '#') {
                return true;
            }
            if (i + 1 < len) {
                char next = content.charAt(i + 1);
                return (ch == '-' && next == '-') || (ch == '/' && next == '/') || (ch == '/' && next == '*');
            }
            return false;
        }

        private static int skipComment(String content, int i, int len) {
            char ch = content.charAt(i);
            if (ch == '#' || (ch == '-') || (ch == '/' && i + 1 < len && content.charAt(i + 1) == '/')) {
                return skipLineComment(content, ch == '#' ? i : i + 1, len);
            }
            // block comment: /* ... */
            return ClickHouseUtils.skipMultiLineComment(content, i + 2, len);
        }

        /**
         * Reads one possibly-nested identifier (components separated by '.') from {@code content}
         * starting at {@code pos[0]}, advances {@code pos[0]} past the identifier, and returns the
         * unescaped column name. Returns an empty string when no identifier can be read.
         */
        private static String readIdentifier(String content, int[] pos, int len) {
            StringBuilder column = new StringBuilder();
            boolean first = true;
            while (pos[0] < len) {
                if (!first) {
                    column.append('.');
                }
                first = false;

                char ch = content.charAt(pos[0]);
                if (ClickHouseSqlUtils.isQuote(ch)) {
                    // Quoted identifier: find matching closing quote (with escape handling)
                    int start = pos[0];
                    pos[0]++;
                    while (pos[0] < len) {
                        char c = content.charAt(pos[0]);
                        if (c == '\\') {
                            pos[0] += 2;
                        } else if (c == ch) {
                            if (pos[0] + 1 < len && content.charAt(pos[0] + 1) == ch) {
                                pos[0] += 2; // doubled quote escape
                            } else {
                                pos[0]++; // closing quote
                                break;
                            }
                        } else {
                            pos[0]++;
                        }
                    }
                    column.append(ClickHouseSqlUtils.unescape(content.substring(start, pos[0])));
                } else if (isIdentifierChar(ch)) {
                    // Unquoted identifier: word characters and dollar signs
                    int start = pos[0];
                    while (pos[0] < len && isIdentifierChar(content.charAt(pos[0]))) {
                        pos[0]++;
                    }
                    column.append(content.substring(start, pos[0]));
                } else {
                    // Unexpected character — skip it to guarantee forward progress
                    pos[0]++;
                    first = true; // undo the dot we didn't actually add
                    continue;
                }

                // Check if followed by '.' (nested identifier continues)
                if (pos[0] < len && content.charAt(pos[0]) == '.') {
                    pos[0]++; // skip the dot, loop continues to read next component
                } else {
                    break; // end of this identifier
                }
            }
            return column.toString();
        }

        private static boolean isIdentifierChar(char ch) {
            return ch == '_' || ch == '$' || (ch >= '0' && ch <= '9')
                    || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
        }

        public ClickHouseSqlStatement parse(String sql) {
            JdbcParseHandler handler = JdbcParseHandler.getInstance();
            ClickHouseSqlStatement[] stmts = ClickHouseSqlParser.parse(sql, handler);
            if (stmts.length > 1) {
                throw new RuntimeException("More than one SQL statement found: " + sql);
            }
            return stmts[0];
        }
    }

    private static class ANTLR4Parser extends SqlParserFacade {

        protected final boolean processUseRolesExpr;

        public ANTLR4Parser(boolean saveRoles) {
            this.processUseRolesExpr = saveRoles;
        }

        @Override
        public ParsedStatement parsedStatement(String sql) {
            ParsedStatement stmt = new ParsedStatement();
            parseSQL(sql, new ParsedStatementListener(stmt, processUseRolesExpr));
            if (stmt.isHasErrors()) {
                stmt.setHasResultSet(true);
            }
            return stmt;
        }

        @Override
        public ParsedPreparedStatement parsePreparedStatement(String sql) {
            ParsedPreparedStatement stmt = new ParsedPreparedStatement();
            parseSQL(sql, new ParsedPreparedStatementListener(stmt, processUseRolesExpr));
            if (stmt.isHasErrors()) {
                stmt.setHasResultSet(true);
                discardValuesListOfRecoveredParseTree(stmt);
                assumeFunctionInValuesListOfRecoveredParseTree(stmt);
            }
            // Combine database and table like JavaCC does
            String tableName = stmt.getTable();
            if (stmt.getDatabase() != null && stmt.getTable() != null) {
                tableName = String.format("%s.%s", stmt.getDatabase(), stmt.getTable());
            }
            stmt.setTable(tableName);

            parseParameters(sql, stmt);
            return stmt;
        }

        /**
         * A statement the grammar cannot match is still given a parse tree, completed by error recovery: a rule context
         * then ends at the token the parser recovered on rather than at the token the rule requires. The values list
         * positions and the value group count are read from such contexts, so they may address only a part of the
         * values list or report a wrong number of groups. Discard them, so that consumers slicing the statement with
         * them use the generic parameter substitution path instead.
         */
        static void discardValuesListOfRecoveredParseTree(ParsedPreparedStatement stmt) {
            LOG.debug("Discarding values list of a statement that could not be parsed without errors");
            stmt.setAssignValuesListStartPosition(-1);
            stmt.setAssignValuesListStopPosition(-1);
            stmt.setAssignValuesGroups(0);
        }

        /**
         * A function call in an insert values list is reported by a listener callback on the parse tree. A statement
         * the grammar cannot match is still given a parse tree, completed by error recovery, which skips the tokens
         * the parser recovered on - a function call among them is never reported, so the values list is reported to
         * hold no function call while it does. Since such a tree cannot tell, assume a function call is present, so
         * that a consumer requiring a values list of parameter placeholders only - the RowBinary insert path - does
         * not take the statement.
         */
        static void assumeFunctionInValuesListOfRecoveredParseTree(ParsedPreparedStatement stmt) {
            if (stmt.isInsert()) {
                LOG.trace("Assuming a function in the values list of an insert into {} that could not be parsed without errors",
                        stmt.getTable());
                stmt.setUseFunction(true);
            }
        }

        protected ClickHouseParser parseSQL(String sql, ClickHouseParserBaseListener listener) {
            CharStream charStream = CharStreams.fromString(sql);
            ClickHouseLexer lexer = new ClickHouseLexer(charStream);
            ClickHouseParser parser = new ClickHouseParser(new CommonTokenStream(lexer));
            parser.removeErrorListeners();
            parser.addErrorListener(new ParserErrorListener());

            ClickHouseParser.QueryStmtContext parseTree = parser.queryStmt();
            IterativeParseTreeWalker.DEFAULT.walk(listener, parseTree);

            return parser;
        }

        private static class ParserErrorListener extends BaseErrorListener {
            @Override
            public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol, int line, int charPositionInLine, String msg, RecognitionException e) {
                // The message is not logged: it quotes the tokens of the statement.
                LOG.debug("SQL syntax error at line: {}, pos: {}", line, charPositionInLine);
            }
        }

        static boolean isStmtWithResultSet(ClickHouseParser.QueryStmtContext stmtContext) {
            ClickHouseParser.QueryContext qCtx = stmtContext.query();
            return qCtx != null && (qCtx.selectStmt() != null || qCtx.selectUnionStmt() != null ||
                    qCtx.showStmt() != null || qCtx.explainStmt() != null || qCtx.describeStmt() != null ||
                    qCtx.existsStmt() != null || qCtx.checkStmt() != null);
        }

        static List<String> processRolesExpr(ClickHouseParser.SetRoleStmtContext ctx) {
            if (ctx.NONE() != null) {
                return Collections.emptyList();
            } else {
                List<String> roles = new ArrayList<>();
                for (ClickHouseParser.IdentifierContext id : ctx.setRolesList().identifier()) {
                    roles.add(SQLUtils.unquoteIdentifier(id.getText()));
                }
                return roles;
            }
        }

        private static class ParsedStatementListener extends ClickHouseParserBaseListener {

            private final ParsedStatement parsedStatement;

            private final boolean processSetRolesExpr;

            public ParsedStatementListener(ParsedStatement parsedStatement, boolean processSetRolesExpr) {
                this.parsedStatement = parsedStatement;
                this.processSetRolesExpr = processSetRolesExpr;
            }

            @Override
            public void visitErrorNode(ErrorNode node) {
                parsedStatement.setHasErrors(true);
            }

            @Override
            public void enterQueryStmt(ClickHouseParser.QueryStmtContext ctx) {
                if (isStmtWithResultSet(ctx)) {
                    parsedStatement.setHasResultSet(true);
                }
            }

            @Override
            public void enterUseStmt(ClickHouseParser.UseStmtContext ctx) {
                if (ctx.databaseIdentifier() != null) {
                    parsedStatement.setUseDatabase(SQLUtils.unquoteIdentifier(ctx.databaseIdentifier().getText()));
                }
            }

            @Override
            public void enterSetRoleStmt(ClickHouseParser.SetRoleStmtContext ctx) {
                if (processSetRolesExpr) {
                    parsedStatement.setRoles(processRolesExpr(ctx));
                }
            }
        }

        protected static class ParsedPreparedStatementListener extends ClickHouseParserBaseListener {

            protected final ParsedPreparedStatement parsedStatement;

            private final boolean processSetRolesExpr;

            public ParsedPreparedStatementListener(ParsedPreparedStatement parsedStatement, boolean processSetRolesExpr) {
                this.parsedStatement = parsedStatement;
                this.processSetRolesExpr = processSetRolesExpr;
            }

            @Override
            public void enterQueryStmt(ClickHouseParser.QueryStmtContext ctx) {
                if (isStmtWithResultSet(ctx)) {
                    parsedStatement.setHasResultSet(true);
                }
            }

            @Override
            public void enterUseStmt(ClickHouseParser.UseStmtContext ctx) {
                if (ctx.databaseIdentifier() != null) {
                    parsedStatement.setUseDatabase(SQLUtils.unquoteIdentifier(ctx.databaseIdentifier().getText()));
                }
            }

            @Override
            public void enterSetRoleStmt(ClickHouseParser.SetRoleStmtContext ctx) {
                if (processSetRolesExpr) {
                    parsedStatement.setRoles(processRolesExpr(ctx));
                }
            }

            @Override
            public void enterColumnExprPrecedence3(ClickHouseParser.ColumnExprPrecedence3Context ctx) {
                super.enterColumnExprPrecedence3(ctx);
            }

            @Override
            public void visitErrorNode(ErrorNode node) {
                parsedStatement.setHasErrors(true);
            }

            @Override
            public void enterInsertParameterFuncExpr(ClickHouseParser.InsertParameterFuncExprContext ctx) {
                parsedStatement.setUseFunction(true);
            }

            @Override
            public void enterAssignmentValuesList(ClickHouseParser.AssignmentValuesListContext ctx) {
                parsedStatement.setAssignValuesListStartPosition(ctx.getStart().getStartIndex());
                parsedStatement.setAssignValuesListStopPosition(ctx.getStop().getStopIndex());
                for (ClickHouseParser.AssignmentValueContext value : ctx.assignmentValue()) {
                    if (!(value instanceof ClickHouseParser.InsertParameterContext)) {
                        parsedStatement.setUseFunction(true);
                        break;
                    }
                }
            }

            @Override
            public void enterTableExprIdentifier(ClickHouseParser.TableExprIdentifierContext ctx) {
                // In an INSERT these are the tables the statement reads (CTE, FROM, subquery). The target
                // is set by enterInsertStmt, which is entered first, and must not be overwritten.
                if (ctx.tableIdentifier() != null && !parsedStatement.isInsert()) {
                    extractAndSetDatabaseAndTable(ctx.tableIdentifier());
                }
            }

            @Override
            public void enterInsertStmt(ClickHouseParser.InsertStmtContext ctx) {
                if (ctx.tableFunctionExpr() != null) {
                    // INSERT INTO [TABLE] FUNCTION f(...) has no plain table to write into, so the
                    // parsed target must not be treated as a table name.
                    parsedStatement.setUseFunction(true);
                }

                ClickHouseParser.TableIdentifierContext tableId = ctx.tableIdentifier();
                if (tableId != null) {
                    extractAndSetDatabaseAndTable(tableId);
                }

                ClickHouseParser.ColumnsClauseContext columns = ctx.columnsClause();
                if (columns != null) {
                    List<ClickHouseParser.NestedIdentifierContext> names = columns.nestedIdentifier();
                    String[] insertColumns = new String[names.size()];
                    for (int i = 0; i < names.size(); i++) {
                        // Unescape each identifier component and rejoin with '.', mirroring how the
                        // table/database identifiers are handled above, so backtick-quoted column
                        // names (e.g. the Nested wire form `directory`.`id`) match the schema columns.
                        insertColumns[i] = names.get(i).identifier().stream()
                                .map(id -> ClickHouseSqlUtils.unescape(id.getText()))
                                .collect(Collectors.joining("."));
                    }
                    parsedStatement.setInsertColumns(insertColumns);
                }

                parsedStatement.setInsert(true);
            }

            /**
             * Extracts database and table from parse tree using grammar structure.
             * Grammar: tableIdentifier = (databaseIdentifier DOT)? identifier
             * The grammar itself defines what's database vs table!
             * 
             * Examples:
             *   table -> databaseIdentifier=null, identifier="table"
             *   db.table -> databaseIdentifier="db", identifier="table"  
             *   a.b.c -> databaseIdentifier="a.b", identifier="c"
             */
            private void extractAndSetDatabaseAndTable(ClickHouseParser.TableIdentifierContext tableId) {
                if (tableId == null) {
                    return;
                }
                
                parsedStatement.setTableIdentifier(tableId.getText());

                // Table is always the standalone identifier (last part)
                if (tableId.identifier() != null) {
                    parsedStatement.setTable(ClickHouseSqlUtils.unescape(tableId.identifier().getText()));
                }
                
                // Database is the databaseIdentifier part (if present)
                if (tableId.databaseIdentifier() != null) {
                    String database = tableId.databaseIdentifier().identifier().stream()
                        .map(id -> ClickHouseSqlUtils.unescape(id.getText()))
                        .collect(Collectors.joining("."));
                    parsedStatement.setDatabase(database);
                }
            }

            @Override
            public void enterDataClauseSelect(ClickHouseParser.DataClauseSelectContext ctx) {
                parsedStatement.setInsertWithSelect(true);
            }

            @Override
            public void enterDataClauseValues(ClickHouseParser.DataClauseValuesContext ctx) {
                parsedStatement.setAssignValuesGroups(ctx.assignmentValues().size());
            }

            @Override
            public void exitInsertParameterFuncExpr(ClickHouseParser.InsertParameterFuncExprContext ctx) {
                parsedStatement.setUseFunction(true);
            }
        }
    }

    private static class ANTLR4AndParamsParser extends ANTLR4Parser {


        public ANTLR4AndParamsParser(boolean saveRoles) {
            super(saveRoles);
        }

        @Override
        public ParsedPreparedStatement parsePreparedStatement(String sql) {
            ParsedPreparedStatement stmt = new ParsedPreparedStatement();
            parseSQL(sql, new ParseStatementAndParamsListener(stmt, processUseRolesExpr));
            if (stmt.isHasErrors()) {
                stmt.setHasResultSet(true);
                discardValuesListOfRecoveredParseTree(stmt);
                assumeFunctionInValuesListOfRecoveredParseTree(stmt);
                reparseParametersOfRecoveredParseTree(sql, stmt);
            }
            // Combine database and table like JavaCC does
            String tableName = stmt.getTable();
            if (stmt.getDatabase() != null && stmt.getTable() != null) {
                tableName = String.format("%s.%s", stmt.getDatabase(), stmt.getTable());
            }
            stmt.setTable(tableName);

            return stmt;
        }

        /**
         * This backend collects the parameter placeholders from the parse tree. A statement the grammar cannot match is
         * still given a parse tree, completed by error recovery, but the tokens the parser recovered on are not part of
         * it: a placeholder inside an expression the grammar could not match never reaches the listener and is lost.
         * Drop what was collected and re-derive the placeholders from the original SQL, as the other backends do.
         */
        static void reparseParametersOfRecoveredParseTree(String sql, ParsedPreparedStatement stmt) {
            LOG.debug("Reparsing parameters of a statement that could not be parsed without errors");
            stmt.resetParameters();
            parseParameters(sql, stmt);
        }

        private static class ParseStatementAndParamsListener extends ParsedPreparedStatementListener {

            public ParseStatementAndParamsListener(ParsedPreparedStatement parsedStatement, boolean processSetRolesExpr) {
                super(parsedStatement, processSetRolesExpr);
            }

            @Override
            public void enterColumnExprParam(ClickHouseParser.ColumnExprParamContext ctx) {
                parsedStatement.appendParameter(ctx.start.getStartIndex());
            }


            @Override
            public void enterCteUnboundColParam(ClickHouseParser.CteUnboundColParamContext ctx) {
                parsedStatement.appendParameter(ctx.start.getStartIndex());
            }

            @Override
            public void enterInsertParameter(ClickHouseParser.InsertParameterContext ctx) {
                parsedStatement.appendParameter(ctx.start.getStartIndex());
            }

            @Override
            public void enterFromClause(ClickHouseParser.FromClauseContext ctx) {
                if (ctx.JDBC_PARAM_PLACEHOLDER() != null) {
                    parsedStatement.appendParameter(ctx.JDBC_PARAM_PLACEHOLDER().getSymbol().getStartIndex());
                }
            }

            @Override
            public void enterViewParam(ClickHouseParser.ViewParamContext ctx) {
                if (ctx.JDBC_PARAM_PLACEHOLDER() != null) {
                    parsedStatement.appendParameter(ctx.JDBC_PARAM_PLACEHOLDER().getSymbol().getStartIndex());
                }
            }
        }
    }

    public static void parseParameters(String originalQuery, ParsedPreparedStatement stmt) {
        int len = originalQuery.length();
        for (int i = 0; i < len; i++) {
            char ch = originalQuery.charAt(i);
            if (ClickHouseUtils.isQuote(ch)) {
                i = ClickHouseUtils.skipQuotedString(originalQuery, i, len, ch) - 1;
            } else if (ch == '?') {
                int idx = ClickHouseUtils.skipContentsUntil(originalQuery, i + 2, len, '?', ':');
                if (idx < len && originalQuery.charAt(idx - 1) == ':' && originalQuery.charAt(idx) != ':'
                        && originalQuery.charAt(idx - 2) != ':') {
                    i = idx - 1;
                } else {
                    stmt.appendParameter(i);
                }
            } else if (ch == ';') {
                continue;
            } else if (isWordChar(ch)) {
                i = skipIdentifier(originalQuery, i, len) - 1;
            } else if (i + 1 < len) {
                char nextCh = originalQuery.charAt(i + 1);
                if ((ch == '-' && nextCh == ch) || (ch == '/' && nextCh == ch) || (ch == '#')) {
                    i = skipLineComment(originalQuery, i + 1, len) - 1;
                } else if (ch == '/' && nextCh == '*') {
                    i = ClickHouseUtils.skipMultiLineComment(originalQuery, i + 2, len) - 1;
                } else if (ch == '$') {
                    i = skipHeredoc(originalQuery, i, len) - 1;
                }
            }
        }
    }

    /**
     * Skips a line comment ({@code --}, {@code //}, {@code #} or {@code #!}) up to and including the
     * terminating newline. An empty comment is terminated by the newline that directly follows the comment
     * marker, so scanning must continue on the next line instead of stopping at the end of the query.
     *
     * @param query      non-null string to scan
     * @param startIndex index of the second character of the comment marker, which is never a newline for
     *                   {@code --} and {@code //}, and is the first comment character for {@code #}
     * @param len        end index, usually length of the given string
     * @return index of the start of the next line, or {@code len} when the comment is not terminated
     */
    private static int skipLineComment(String query, int startIndex, int len) {
        int index = query.indexOf('\n', startIndex);
        return index < 0 || index >= len ? len : index + 1;
    }

    /**
     * Skips an identifier, which the server reads as a run of word characters and dollar signs (e.g.
     * {@code a$b}, {@code a$x$} or {@code a$$b$}). A dollar sign inside such a run continues the
     * identifier and never opens a heredoc, so the whole run must be consumed before the scan looks
     * for a heredoc again.
     *
     * @param query      non-null string to scan
     * @param startIndex index of the first character of the identifier
     * @param len        end index, usually length of the given string
     * @return index next to the last character of the identifier
     */
    private static int skipIdentifier(String query, int startIndex, int len) {
        int index = startIndex + 1;
        while (index < len && (isWordChar(query.charAt(index)) || query.charAt(index) == '$')) {
            index++;
        }
        return index;
    }

    /**
     * Skips a heredoc (dollar quoted string) like {@code $$...$$} or {@code $tag$...$tag$}, where the tag
     * may only contain word characters. When there is no heredoc at {@code startIndex} the dollar sign is
     * treated as an ordinary character: a dollar sign without a matching closing tag does not open a
     * heredoc. A dollar sign that belongs to an identifier never reaches this method, because
     * {@link #skipIdentifier(String, int, int)} consumes the identifier first.
     *
     * @param query      non-null string to scan
     * @param startIndex index of the dollar sign that may open a heredoc
     * @param len        end index, usually length of the given string
     * @return index next to the closing tag, or {@code startIndex + 1} when there is no heredoc
     */
    private static int skipHeredoc(String query, int startIndex, int len) {
        int tagEndIndex = query.indexOf('$', startIndex + 1);
        if (tagEndIndex < 0 || tagEndIndex >= len) {
            return startIndex + 1;
        }

        for (int i = startIndex + 1; i < tagEndIndex; i++) {
            if (!isWordChar(query.charAt(i))) {
                return startIndex + 1;
            }
        }

        String tag = query.substring(startIndex, tagEndIndex + 1);
        int closingTagIndex = query.indexOf(tag, tagEndIndex + 1);
        if (closingTagIndex < 0 || closingTagIndex + tag.length() > len) {
            return startIndex + 1;
        }
        return closingTagIndex + tag.length();
    }

    private static boolean isWordChar(char ch) {
        return ch == '_' || (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
    }


    public enum SQLParser {
        /**
         * JavaCC used to determine sql type (SELECT, INSERT, etc.) and extract some information
         * Separate procedure parses sql for `?` parameter placeholders.
         */
        JAVACC,

        /**
         * ANTLR4 used to determine sql type (SELECT, INSERT, etc.) and extract some information and parameters
         */
        ANTLR4_PARAMS_PARSER,

        /**
         * ANTLR4 used to determine sql type (SELECT, INSERT, etc.), extract some information.
         * Separate procedure parses sql for `?` parameter placeholders.
         */
        ANTLR4
    }

    public static SqlParserFacade getParser(String name, JdbcConfiguration jdbcConfiguration) throws SQLException {
        try {
            boolean saveRoles = Boolean.parseBoolean(jdbcConfiguration.getDriverProperty(DriverProperties.REMEMBER_LAST_SET_ROLES.getKey(),
                    DriverProperties.REMEMBER_LAST_SET_ROLES.getDefaultValue()));
            SQLParser parserSelection = SQLParser.valueOf(name);
            switch (parserSelection) {
                case JAVACC:
                    return new JavaCCParser(saveRoles);
                case ANTLR4_PARAMS_PARSER:
                    return new ANTLR4AndParamsParser(saveRoles);
                case ANTLR4:
                    return new ANTLR4Parser(saveRoles);
            }
            throw new SQLException("Unsupported parser: " + parserSelection);
        } catch (IllegalArgumentException e) {
            throw new SQLException("Unknown parser: " + name);
        }
    }
}
