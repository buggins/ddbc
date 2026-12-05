module ddbc.test.common;

import std.conv : to;
import std.stdio : stdout, writeln;

import dunit;
import ddbc.core : Connection, SQLErrorKind, Statement;
import ddbc.common : createConnection;

class DdbcTestFixture {

    mixin UnitTest;

    protected Connection conn;

    private immutable string connectionString;
    private immutable string setupSql;
    private immutable string teardownSql;

    /// A URL item without `=` is refused (#215): the fixture's URL with such an item appended.
    protected void checkBareUrlItem() {
        import std.exception : assertThrown;
        import std.string : indexOf;
        import ddbc.core : SQLException;

        string url = connectionString ~ (connectionString.indexOf('?') >= 0 ? ",bare" : "?bare");
        assertThrown!SQLException(createConnection(url));
    }

    public this(string connectionString = null, string setupSql = null, string teardownSql = null) {
        this.connectionString = connectionString;
        this.setupSql = setupSql;
        this.teardownSql = teardownSql;

        static if (__traits(compiles, (){ import std.logger; } )) {
            import std.logger : globalLogLevel, sharedLog, LogLevel;
            import std.logger.core : StdForwardLogger;
        } else {
            import std.experimental.logger : globalLogLevel, sharedLog, LogLevel;
            import std.experimental.logger.core : StdForwardLogger;
        }

        //pragma(msg, "Setting 'std.logger : sharedLog' to use 'stdout' logging...");
        globalLogLevel(LogLevel.all);
        //import std.logger.filelogger : FileLogger;
        //sharedLog = new FileLogger(stdout);
        //sharedLog = new StdForwardLogger(LogLevel.all);
    }

    @BeforeEach
    public void setUp() {
        //debug writeln("@BeforeEach : creating db connection : " ~ this.connectionString);
        conn = createConnection(this.connectionString);
        conn.setAutoCommit(true);

        Statement stmt = conn.createStatement();
        scope(exit) stmt.close();

        // fill database with test data
        if(this.setupSql !is null) {
            stmt.executeUpdate(this.setupSql);
        }
    }

    @AfterEach
    public void tearDown() {
        if (!conn.getAutoCommit())
            conn.rollback(); // a failed test may leave a transaction the server rolled back
        conn.setAutoCommit(true);
        //debug writeln("@AfterEach : tear down data");
        Statement stmt = conn.createStatement();
        //scope(exit) stmt.close();

        // fill database with test data
        if(this.teardownSql !is null) {
            stmt.executeUpdate(this.teardownSql);
        }
        //debug writeln("@AfterEach : closing statement");
        stmt.close();
        //debug writeln("@AfterEach : closing db connection");
        conn.close();
    }
}

/// The entity of `checkPodsRanges`: table `pods_item`.
struct PodsItem {
    long id;
    string name;
}

/++
pods ranges and `get!T` (#220): calling `empty` again doesn't skip a row; a copy of
a range (as `foreach` makes) and the range itself close the same result without an
error; `get!T` throws for a missing row and closes its result. Also closes a result
twice directly, which does nothing.

Params:
    conn = the connection; the caller creates table `pods_item` (`id` integer, `name`
        string) with the rows (1, 'a'), (2, 'b'), (3, 'c').
+/
void checkPodsRanges(Connection conn) {
    import std.exception : assertThrown, collectException;
    import ddbc.core : ResultSet, SQLException;
    import ddbc.pods : get, select;

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    {
        auto items = stmt.select!PodsItem.orderBy("id");
        assertFalse(items.empty);
        assertFalse(items.empty); // asking again doesn't move on
        assertEquals(1L, items.front.id);
        long[] ids;
        foreach (item; items) // a copy of the range, which closes the result when it ends
            ids ~= item.id;
        assertEquals([1L, 2, 3], ids);
    } // the range closes the same result again
    {
        long id;
        string name;
        auto rows = stmt.select!()("SELECT id, name FROM pods_item ORDER BY id", id, name);
        assertFalse(rows.empty);
        assertFalse(rows.empty);
        long[] ids;
        foreach (row; rows)
            ids ~= id;
        assertEquals([1L, 2, 3], ids);
    }
    {
        // the original after a copy has iterated: at the end, not row 1 again
        auto items = stmt.select!PodsItem.orderBy("id");
        foreach (item; items) {
        }
        assertTrue(items.empty);
    }
    {
        // a copy made before the first empty() shares the position; front reads the first row by itself
        auto items = stmt.select!PodsItem.orderBy("id");
        auto copy = items;
        assertEquals(1L, items.front.id);
        assertEquals(1L, copy.front.id);
        copy.popFront();
        assertEquals(2L, items.front.id);
        // popFront without empty() in between uses up one row each time
        items.popFront();
        items.popFront();
        assertTrue(items.empty && copy.empty);
    }
    assertEquals("b", stmt.get!PodsItem(2).name);
    auto missing = collectException!SQLException(stmt.get!PodsItem(42));
    assertTrue(missing !is null && missing.getSQLState() == "02000");
    assertEquals(3L, stmt.get!PodsItem("name = 'c'").id);
    assertThrown!SQLException(stmt.get!PodsItem("name = 'z'"));
    // get!T closed its result: another statement on the same connection runs without closing anything
    {
        Statement other = conn.createStatement();
        scope(exit) other.close();
        ResultSet probe = other.executeQuery("SELECT COUNT(*) FROM pods_item");
        scope(exit) probe.close();
        assertTrue(probe.next());
        assertEquals(3L, probe.getLong(1));
    }
    // closing a result twice does nothing, and the statement is still usable
    ResultSet rs = stmt.executeQuery("SELECT id FROM pods_item ORDER BY id");
    assertTrue(rs.next());
    rs.close();
    rs.close();
    rs = stmt.executeQuery("SELECT id FROM pods_item ORDER BY id");
    scope(exit) rs.close();
    assertTrue(rs.next());
    assertEquals(1L, rs.getLong(1));
}

/++
`getString` of SQL Server's date and time types gives SQL Server's text, with the
column's fraction digits, the same in the ODBC and the native driver (#208).
+/
void checkSqlServerTemporalText(Connection conn) {
    import ddbc.core : ResultSet;

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    ResultSet rs = stmt.executeQuery("SELECT CAST('2026-11-23 12:34:56.1234567' AS datetime2(7)), "
            ~ "CAST('2026-11-23 12:34:56.1234567' AS datetime2(3)), CAST('2026-11-23 12:34:56.123' AS datetime), "
            ~ "CAST('2026-11-23' AS date), CAST('2026-11-23 12:34:56.1234567 +01:00' AS datetimeoffset(7)), "
            ~ "CAST('12:34:56.1234567' AS time(7)), CAST('2026-11-23 12:34:56' AS datetime2(0)), "
            ~ "CAST('2026-11-23 12:34:00' AS smalldatetime), CAST('2026-11-23 12:34:56.1' AS datetime2(7)), "
            ~ "CAST('2026-11-23 12:34:56.000' AS datetime), CAST('2026-11-23 12:34:56 +01:00' AS datetimeoffset(0)), "
            ~ "CAST('0001-01-01 00:00:00' AS datetime2(7)), CAST('9999-12-31 23:59:59.9999999' AS datetime2(7))");
    scope(exit) rs.close();
    assertTrue(rs.next());
    immutable expected = ["2026-11-23 12:34:56.1234567", "2026-11-23 12:34:56.123", "2026-11-23 12:34:56.123",
        "2026-11-23", "2026-11-23 12:34:56.1234567 +01:00", "12:34:56.1234567", "2026-11-23 12:34:56",
        "2026-11-23 12:34:00", "2026-11-23 12:34:56.1000000", "2026-11-23 12:34:56.000", "2026-11-23 12:34:56 +01:00",
        "0001-01-01 00:00:00.0000000", "9999-12-31 23:59:59.9999999"];
    foreach (i, text; expected)
        assertEquals(text, rs.getString(cast(int) i + 1));
}

/++
`executeUpdate` with an insert id gives SQL Server's `SCOPE_IDENTITY()` of the statement as a `long`, or an
empty Variant when it inserted no identity value, the same in the ODBC and the native driver (#210). A
prepared statement stays usable afterwards.
+/
void checkSqlServerInsertId(Connection conn) {
    import std.exception : assertThrown;
    import std.variant : Variant;
    import ddbc.core : PreparedStatement, ResultSet, SQLException;

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    stmt.executeUpdate("DROP TABLE IF EXISTS insert_ids; DROP TABLE IF EXISTS insert_ids_other");
    scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS insert_ids; DROP TABLE IF EXISTS insert_ids_other");
    stmt.executeUpdate("CREATE TABLE insert_ids (id INT IDENTITY(1, 1) PRIMARY KEY, x INT UNIQUE, s NVARCHAR(20))");
    stmt.executeUpdate("CREATE TABLE insert_ids_other (id INT IDENTITY(100, 1), x INT)");

    void expectId(long expected, Variant id) {
        assertTrue(id.type == typeid(long), id.type.toString);
        assertEquals(expected, id.get!long);
    }

    Variant id;
    // a quote in the query (the ODBC driver runs it in an sp_executesql string)
    assertEquals(1, stmt.executeUpdate("INSERT INTO insert_ids (x, s) VALUES (1, N'it''s')", id));
    expectId(1, id);
    // the id of this statement, not of another table's insert before it
    stmt.executeUpdate("INSERT INTO insert_ids_other (x) VALUES (1)");
    assertEquals(1, stmt.executeUpdate("INSERT INTO insert_ids (x) VALUES (2)", id));
    expectId(2, id);
    // an OUTPUT clause gives a result of its own: the id is still SCOPE_IDENTITY()
    assertEquals(1, stmt.executeUpdate("INSERT INTO insert_ids (x) OUTPUT INSERTED.x VALUES (30)", id));
    expectId(3, id);
    // also one that isn't a number (it isn't read as the id)
    assertEquals(1, stmt.executeUpdate("INSERT INTO insert_ids (x, s) OUTPUT INSERTED.s, INSERTED.id VALUES (31, N'out')", id));
    expectId(4, id);
    // ODBC escapes: T-SQL parses these itself, also in the ODBC driver's sp_executesql string
    assertEquals(1, stmt.executeUpdate("INSERT INTO insert_ids (x, s) VALUES (32, {fn CONCAT(N'a', N'b')})", id));
    expectId(5, id);
    // no identity value inserted: empty, not the id of the insert before
    assertEquals(0, stmt.executeUpdate("INSERT INTO insert_ids (x) SELECT 1 WHERE 1 = 0", id));
    assertFalse(id.hasValue);
    assertEquals(5, stmt.executeUpdate("UPDATE insert_ids SET s = s", id));
    assertFalse(id.hasValue);

    PreparedStatement ps = conn.prepareStatement("INSERT INTO insert_ids (x) VALUES (?)");
    scope(exit) ps.close();
    stmt.executeUpdate("INSERT INTO insert_ids_other (x) VALUES (2)");
    ps.setInt(1, 4);
    assertEquals(1, ps.executeUpdate(id));
    expectId(6, id); // the prepared statement's own insert, not an earlier one of the session
    ps.setInt(1, 5);
    assertEquals(1, ps.executeUpdate(id));
    expectId(7, id);
    ps.setInt(1, 6);
    assertEquals(1, ps.executeUpdate()); // still usable without an id
    ps.setInt(1, 7);
    assertEquals(1, ps.executeUpdate(id));
    expectId(9, id);
    ps.setInt(1, 7); // a duplicate: the error, then the statement still works
    assertThrown!SQLException(ps.executeUpdate(id));
    ps.setInt(1, 8);
    assertEquals(1, ps.executeUpdate(id));
    expectId(11, id); // the failed insert used up identity value 10

    PreparedStatement count = conn.prepareStatement("SELECT COUNT(*) FROM insert_ids WHERE x > ?");
    scope(exit) count.close();
    count.setInt(1, 0);
    ResultSet rs = count.executeQuery();
    assertTrue(rs.next());
    assertEquals(10, rs.getInt(1));
    rs.close();
    rs = stmt.executeQuery("SELECT s FROM insert_ids WHERE id IN (1, 5) ORDER BY id");
    scope(exit) rs.close();
    assertTrue(rs.next());
    assertEquals("it's", rs.getString(1));
    assertTrue(rs.next());
    assertEquals("ab", rs.getString(1));
}

/// A POD for checkPodsBindValues; its name is the table's.
struct pod_times {
    import std.datetime : Date, DateTime;
    import std.typecons : Nullable;

    long id;
    string name;
    DateTime created;
    Date born;
    Nullable!DateTime seen;
    Nullable!Date due;
    Nullable!int n;
    Nullable!(int, -1) lvl;
}

/++
pods `insert` and `update` bind the members as parameters, so the database stores what the typed setters write,
also for dates, times and `Nullable` members (#224).

Params:
    conn = the connection.
    emptyStringIsNull = the database stores an empty string as NULL (Oracle).

The caller creates table `pod_times` with a generated `id`, `name` (string, NOT NULL), `created` (date-time),
`born` (date), `seen` (date-time), `due` (date), `n` and `lvl` (integer).
+/
void checkPodsBindValues(Connection conn, bool emptyStringIsNull = false) {
    import std.conv : to;
    import std.datetime : Date, DateTime;
    import ddbc.core : PreparedStatement, ResultSet;
    import ddbc.pods : get, insert, update;

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    pod_times o;
    o.name = `O'Brien \ "quoted"`;
    o.created = DateTime(2019, 9, 15, 15, 18, 51);
    o.born = Date(2019, 9, 15);
    o.seen = DateTime(2020, 1, 2, 3, 4, 5);
    o.due = Date(2020, 1, 2);
    o.n = 5;
    o.lvl = 3;
    assertTrue(stmt.insert(o));
    assertTrue(o.id > 0);

    // the same values through the typed setters: stored the same way
    PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO pod_times (name, created, born, seen, due, n) VALUES (?, ?, ?, ?, ?, ?)");
    scope(exit) ps.close();
    ps.setString(1, "reference");
    ps.setDateTime(2, o.created);
    ps.setDate(3, o.born);
    ps.setDateTime(4, o.seen.get);
    ps.setDate(5, o.due.get);
    ps.setInt(6, 5);
    assertEquals(1, ps.executeUpdate());
    {
        ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM pod_times a, pod_times b WHERE a.id = "
                ~ to!string(o.id) ~ " AND b.name = 'reference' AND a.created = b.created AND a.born = b.born "
                ~ "AND a.seen = b.seen AND a.due = b.due AND a.n = b.n");
        scope(exit) rs.close();
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
    }

    pod_times r = stmt.get!pod_times(o.id);
    assertEquals(o.name, r.name);
    assertEquals(o.created, r.created);
    assertEquals(o.born, r.born);
    assertEquals(o.seen.get, r.seen.get);
    assertEquals(o.due.get, r.due.get);
    assertEquals(5, r.n.get);
    {
        // (pods' get reads only Nullable!T, so through SQL)
        ResultSet rs = stmt.executeQuery("SELECT lvl FROM pod_times WHERE id = " ~ to!string(o.id));
        scope(exit) rs.close();
        assertTrue(rs.next());
        assertEquals(3, rs.getInt(1));
    }

    // NULLs from null Nullables
    o.name = "it's updated";
    o.seen.nullify();
    o.due.nullify();
    o.n.nullify();
    o.lvl.nullify();
    o.created = DateTime(2021, 12, 31, 23, 59, 58);
    assertTrue(stmt.update(o));
    r = stmt.get!pod_times(o.id);
    assertEquals("it's updated", r.name);
    assertEquals(o.created, r.created);
    assertTrue(r.seen.isNull && r.due.isNull && r.n.isNull);
    {
        ResultSet rs = stmt.executeQuery("SELECT lvl FROM pod_times WHERE id = " ~ to!string(o.id));
        scope(exit) rs.close();
        assertTrue(rs.next());
        assertTrue(rs.isNull(1)); // a null Nullable!(int, -1) is NULL
    }

    // a null string is written as an empty one, as before
    if (!emptyStringIsNull) {
        o.name = null;
        assertTrue(stmt.update(o));
        ResultSet rs = stmt.executeQuery("SELECT name FROM pod_times WHERE id = " ~ to!string(o.id));
        scope(exit) rs.close();
        assertTrue(rs.next());
        assertEquals("", rs.getString(1));
        assertFalse(rs.wasNull());
    }
}

/++
`executeQuery` of a batch reports the errors of the statements after the first one: the end of `next()` and
`ResultSet.close()` read the rest of the batch and throw its first error. Another execution on the statement
abandons the result: the rest of the batch still runs (#213).
+/
void checkSqlServerQueryBatchErrors(Connection conn) {
    import std.exception : assertThrown, collectException;
    import ddbc.core : PreparedStatement, ResultSet, SQLException;

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    stmt.executeUpdate("DROP TABLE IF EXISTS query_batch");
    scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS query_batch");
    stmt.executeUpdate("CREATE TABLE query_batch (id INT PRIMARY KEY)");
    stmt.executeUpdate("INSERT INTO query_batch VALUES (1)");

    bool exists(int id) {
        Statement s = conn.createStatement();
        scope(exit) s.close();
        ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM query_batch WHERE id = " ~ to!string(id));
        scope(exit) rs.close();
        assertTrue(rs.next());
        return rs.getInt(1) == 1;
    }

    // the end of the rows: the duplicate key of the second statement
    ResultSet rs = stmt.executeQuery("SELECT 1; INSERT INTO query_batch VALUES (1)");
    assertTrue(rs.next());
    assertEquals(1, rs.getInt(1));
    auto e = collectException!SQLException(rs.next());
    assertTrue(e !is null);
    assertEquals(2627, e.getErrorCode()); // duplicate key (the native driver has no SQLSTATE)
    assertFalse(rs.next()); // then just the end
    rs.close();

    // the first error of several; the statements between them run
    rs = stmt.executeQuery("SELECT 1; INSERT INTO query_batch VALUES (1); INSERT INTO query_batch VALUES (2); "
            ~ "SELECT 1 / 0");
    assertTrue(rs.next());
    e = collectException!SQLException(rs.next());
    assertTrue(e !is null);
    assertEquals(2627, e.getErrorCode()); // duplicate key (the native driver has no SQLSTATE)
    rs.close();
    assertTrue(exists(2));

    // closed before the end of the rows
    rs = stmt.executeQuery("SELECT 1 UNION ALL SELECT 2; INSERT INTO query_batch VALUES (1)");
    assertTrue(rs.next());
    assertThrown!SQLException(rs.close());
    rs.close(); // again: nothing
    // also after isLast() read ahead (the native driver then has the error already)
    rs = stmt.executeQuery("SELECT 1; INSERT INTO query_batch VALUES (1)");
    assertTrue(rs.next());
    assertFalse(rs.isLast());
    assertThrown!SQLException(rs.close());
    rs = stmt.executeQuery("SELECT 1 UNION ALL SELECT 2; INSERT INTO query_batch VALUES (3)");
    assertTrue(rs.next());
    rs.close();
    assertTrue(exists(3));

    // abandoned by another execution on the statement: the rest of the batch runs, its error isn't thrown
    rs = stmt.executeQuery("SELECT 1 UNION ALL SELECT 2; INSERT INTO query_batch VALUES (4); "
            ~ "INSERT INTO query_batch VALUES (1)");
    assertTrue(rs.next());
    ResultSet other = stmt.executeQuery("SELECT 5");
    assertTrue(other.next());
    assertEquals(5, other.getInt(1));
    other.close();
    assertTrue(exists(4));

    // the first statement fails: the rest runs, and the error is thrown, by executeQuery (ODBC: the driver returns
    // it from the execute call) or at the end of the rows (native: mssql-native throws when the response ends)
    e = collectException!SQLException({
        rs = stmt.executeQuery("INSERT INTO query_batch VALUES (1); INSERT INTO query_batch VALUES (6); SELECT 1");
        while (rs.next()) {}
        rs.close();
    }());
    assertTrue(e !is null);
    assertEquals(2627, e.getErrorCode());
    assertTrue(exists(6));

    // an error in the rows ends them: thrown once, then the end, and close() doesn't throw it again
    rs = stmt.executeQuery("SELECT 1 / (5000 - ROW_NUMBER() OVER (ORDER BY (SELECT 1))) FROM sys.all_columns a "
            ~ "CROSS JOIN sys.all_columns b");
    int rows;
    e = collectException!SQLException({ while (rs.next()) rows++; }());
    assertTrue(e !is null);
    assertEquals(8134, e.getErrorCode()); // divide by zero
    assertTrue(rows > 0 && rows < 5000);
    assertFalse(rs.next());
    rs.close();

    // a prepared statement, executed again afterwards
    PreparedStatement ps = conn.prepareStatement("SELECT ?; INSERT INTO query_batch VALUES (1)");
    scope(exit) ps.close();
    foreach (i; 0 .. 2) {
        ps.setInt(1, 7);
        rs = ps.executeQuery();
        assertTrue(rs.next());
        assertEquals(7, rs.getInt(1));
        assertThrown!SQLException(rs.next());
        rs.close();
    }
}

/++
A NULL is an empty `Variant` in every driver: `getVariant` gives one (`hasValue` false, not `Variant(null)`), and
`setVariant` binds both an empty `Variant` and `Variant(null)` as NULL, so a value read with `getVariant` can be
bound again. An empty string is not NULL (#229).

Params:
    conn = the connection.
    table = a table with an integer column `id`, a nullable integer column `n` and a nullable string column `s`,
        created by the caller.
    emptyStringIsNull = the database stores an empty string as NULL (Oracle).
+/
void checkNullVariants(Connection conn, string table, bool emptyStringIsNull = false) {
    import std.conv : to;
    import std.variant : Variant;
    import ddbc.core : PreparedStatement, ResultSet;

    PreparedStatement insert = conn.prepareStatement("INSERT INTO " ~ table ~ " (id, n, s) VALUES (?, ?, ?)");
    scope(exit) insert.close();
    void add(int id, Variant n, Variant s) {
        insert.setInt(1, id);
        insert.setVariant(2, n);
        insert.setVariant(3, s);
        insert.executeUpdate();
    }
    add(1, Variant(), Variant());
    add(2, Variant(null), Variant(null));
    add(3, Variant(7L), Variant(""));
    add(4, Variant(8L), Variant("x"));

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    void check(int first) {
        ResultSet rs = stmt.executeQuery("SELECT id, n, s FROM " ~ table ~ " WHERE id >= " ~ to!string(first)
                ~ " AND id < " ~ to!string(first + 4) ~ " ORDER BY id");
        scope(exit) rs.close();
        foreach (i; 0 .. 2) {
            assertTrue(rs.next());
            foreach (column; 2 .. 4) {
                assertFalse(rs.getVariant(column).hasValue);
                assertTrue(rs.wasNull());
                assertTrue(rs.isNull(column));
            }
            assertTrue(rs.getString(3) is null); // a NULL, unlike an empty string
        }
        assertTrue(rs.next());
        assertTrue(rs.getVariant(2).hasValue);
        assertFalse(rs.wasNull());
        assertEquals(7L, rs.getLong(2));
        assertEquals(!emptyStringIsNull, rs.getVariant(3).hasValue);
        assertEquals(emptyStringIsNull, rs.wasNull());
        if (!emptyStringIsNull)
            assertEquals("", rs.getString(3));
        assertTrue(rs.next());
        assertEquals("x", rs.getString(3));
        assertFalse(rs.next());
    }
    check(1);

    // the values getVariant gives, bound again
    Variant[3][] rows;
    {
        ResultSet rs = stmt.executeQuery("SELECT id, n, s FROM " ~ table ~ " ORDER BY id");
        scope(exit) rs.close();
        while (rs.next())
            rows ~= [rs.getVariant(1), rs.getVariant(2), rs.getVariant(3)];
    }
    assertEquals(4, cast(int) rows.length);
    foreach (i, row; rows)
        add(cast(int) i + 11, row[1], row[2]);
    check(11);
}

/++
`setBytes` and `setUbytes` bind a `null` array as NULL and an empty one as an
empty value, which reads back as not NULL (#239).

Params:
    conn = the connection.
    table = a table with an integer column `id` and a nullable binary or string column `b`, created by the caller.
+/
void checkBytesNullAndEmpty(Connection conn, string table) {
    import std.conv : to;
    import ddbc.core : PreparedStatement, ResultSet;

    PreparedStatement insert = conn.prepareStatement("INSERT INTO " ~ table ~ " (id, b) VALUES (?, ?)");
    scope(exit) insert.close();
    void add(int id, void delegate() bind) {
        insert.setInt(1, id);
        bind();
        assertEquals(1, insert.executeUpdate());
    }
    ubyte[] nullUbytes;
    byte[] nullBytes;
    // an empty array that is not null: `[]` and `new ubyte[0]` are null arrays in D
    ubyte[] emptyUbytes = (new ubyte[1])[0 .. 0];
    byte[] emptyBytes = (new byte[1])[0 .. 0];
    add(1, { insert.setUbytes(2, nullUbytes); });
    add(2, { insert.setUbytes(2, emptyUbytes); });
    add(3, { insert.setBytes(2, nullBytes); });
    add(4, { insert.setBytes(2, emptyBytes); });
    add(5, { insert.setUbytes(2, cast(ubyte[]) [0x41, 0x42]); });

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    ResultSet rs = stmt.executeQuery("SELECT id, b FROM " ~ table ~ " ORDER BY id");
    scope(exit) rs.close();
    foreach (id; 1 .. 6) {
        assertTrue(rs.next());
        assertEquals(id, rs.getInt(1));
        const value = rs.getUbytes(2);
        const isNull = rs.wasNull();
        const signed = rs.getBytes(2);
        assertEquals(isNull, rs.wasNull());
        assertTrue(cast(const(ubyte)[]) signed == value, "row " ~ to!string(id) ~ ": getBytes and getUbytes differ");
        if (id == 1 || id == 3)
            assertTrue(isNull, "row " ~ to!string(id) ~ ": a null array was not bound as NULL");
        else if (id == 5)
            assertTrue(!isNull && value == cast(ubyte[]) [0x41, 0x42], "row 5: the value differs");
        else {
            assertTrue(!isNull && value.length == 0, "row " ~ to!string(id) ~ ": an empty array was not bound as an empty value");
            // read back as a non-null empty array, so that binding it again doesn't store a NULL
            assertTrue(value !is null && signed !is null, "row " ~ to!string(id) ~ ": an empty value was read as a null array");
        }
    }
    assertFalse(rs.next());
}

/++
`setVariant` binds `const` and `immutable` values as their unqualified types
(#238): integers, `Date`, `DateTime`, strings and byte arrays, read back with the typed getters.

Params:
    conn = the connection.
    table = a table with columns `id` (integer), `n` (64-bit integer), `d` (date),
        `dt` (date and time), `s` (string) and `b` (binary), created by the caller.
+/
void checkQualifiedVariants(Connection conn, string table) {
    import std.datetime : Date, DateTime;
    import std.variant : Variant;
    import ddbc.core : PreparedStatement, ResultSet;

    const long number = -42;
    immutable date = Date(2019, 9, 15);
    const dateTime = DateTime(2019, 9, 15, 15, 18, 51);
    const(char)[] text = "qualified"; // (a const(string) is a plain string inside a Variant)
    immutable(ubyte)[] bytes = [0x41, 0x42];
    Variant[] qualified = [Variant(number), Variant(date), Variant(dateTime), Variant(text), Variant(bytes)];
    Variant[] plain = [Variant(-42L), Variant(Date(2019, 9, 15)), Variant(DateTime(2019, 9, 15, 15, 18, 51)),
        Variant("qualified"), Variant(cast(ubyte[]) [0x41, 0x42])];

    // row 1 with qualified values, row 2 with the same values unqualified: both must be stored alike
    PreparedStatement insert = conn.prepareStatement("INSERT INTO " ~ table ~ " (id, n, d, dt, s, b) VALUES (?, ?, ?, ?, ?, ?)");
    scope(exit) insert.close();
    foreach (id, values; [qualified, plain]) {
        insert.setVariant(1, id == 0 ? Variant(cast(immutable) 1) : Variant(2));
        foreach (i, v; values)
            insert.setVariant(cast(int) i + 2, v);
        assertEquals(1, insert.executeUpdate());
    }
    // either set of values as query parameters finds both rows
    PreparedStatement count = conn.prepareStatement("SELECT COUNT(*) FROM " ~ table ~ " WHERE n = ? AND d = ? AND dt = ? AND s = ? AND b = ?");
    scope(exit) count.close();
    foreach (name, values; ["qualified": qualified, "plain": plain]) {
        foreach (i, v; values)
            count.setVariant(cast(int) i + 1, v);
        ResultSet rs = count.executeQuery();
        scope(exit) rs.close();
        assertTrue(rs.next());
        assertEquals(2L, rs.getLong(1), name ~ " parameters: the rows were stored differently");
    }
    // and the typed getters read the qualified row back
    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    ResultSet rs = stmt.executeQuery("SELECT n, d, dt, s FROM " ~ table ~ " WHERE id = 1");
    scope(exit) rs.close();
    assertTrue(rs.next());
    assertEquals(number, rs.getLong(1));
    assertEquals(date, rs.getDate(2));
    assertEquals(cast(DateTime) dateTime, rs.getDateTime(3));
    assertEquals("qualified", rs.getString(4));
    // (the bytes are compared by the count above: getUbytes on MySQL and ODBC binary columns is #239)
}

/++
Round trip of exact decimals through `setDecimal`/`setVariant` and `getDecimal`,
for the decimal tests of each database. The table must have the columns
`id` (integer), `amount` and `missing` (both nullable decimals with scale 4),
and be empty.

Params:
    conn = the connection.
    table = the table name, as written in SQL.
    exactScale = whether the database keeps the declared scale (`12.3400`);
        SQLite stores decimals as REAL, so only the values are compared there.
    values = the values to store; they must fit the column.
+/
void checkDecimalRoundTrip(Connection conn, string table, bool exactScale, string[] values) {
    import std.variant : Variant;
    import ddbc.core : Decimal, PreparedStatement, ResultSet, SqlType;

    PreparedStatement insert = conn.prepareStatement("INSERT INTO " ~ table ~ " (id, amount, missing) VALUES (?, ?, ?)");
    scope(exit) insert.close();
    foreach (i, v; values) {
        insert.setInt(1, cast(int) i + 1);
        insert.setDecimal(2, Decimal.fromString(v));
        insert.setNull(3, SqlType.DECIMAL);
        assertEquals(1, insert.executeUpdate());
    }
    // A Variant holding a Decimal
    insert.setInt(1, cast(int) values.length + 1);
    insert.setVariant(2, Variant(Decimal.fromString("7.5")));
    insert.setVariant(3, Variant(Decimal.fromString("-1")));
    assertEquals(1, insert.executeUpdate());

    Statement stmt = conn.createStatement();
    scope(exit) stmt.close();
    ResultSet rs = stmt.executeQuery("SELECT id, amount, missing FROM " ~ table ~ " ORDER BY id");
    scope(exit) rs.close();
    foreach (v; values) {
        assertTrue(rs.next());
        const expected = Decimal.fromString(v);
        const got = rs.getDecimal(2);
        if (exactScale)
            assertEquals(expected.toFixedString(), got.toFixedString()); // exact, with the column's scale
        else
            assertEquals(expected.toString(), got.toString());
        assertTrue(rs.getDecimal("amount") == expected);
        assertTrue(rs.getDecimal(3) == Decimal.init);
        assertTrue(rs.wasNull());
    }
    assertTrue(rs.next());
    assertEquals(exactScale ? "7.5000" : "7.5", rs.getDecimal(2).toFixedString());
    assertTrue(rs.getDecimal("missing") == Decimal.fromString("-1"));
    assertFalse(rs.wasNull());
    assertFalse(rs.next());
}

/// Makes `victim` the victim of a deadlock with `other` on SQL Server (both with auto-commit off): each updates a row
/// of `table` (columns `id`, `v`, rows 1 and 2) that the other then needs; `other` waits in a thread. Returns the
/// victim's exception (error 1205; the server rolls its whole transaction back), null if there was none (#241).
Exception provokeSqlServerDeadlock(Connection victim, Connection other, string table) {
    import core.thread : Thread;
    import core.time : msecs;

    Statement sv = victim.createStatement();
    scope (exit)
        sv.close();
    Statement so = other.createStatement();
    scope (exit)
        so.close();
    sv.executeUpdate("SET DEADLOCK_PRIORITY LOW");
    sv.executeUpdate("UPDATE " ~ table ~ " SET v = 1 WHERE id = 1");
    so.executeUpdate("UPDATE " ~ table ~ " SET v = 2 WHERE id = 2");
    Exception otherError;
    void blockOnRow1() {
        try
            so.executeUpdate("UPDATE " ~ table ~ " SET v = 2 WHERE id = 1");
        catch (Exception e)
            otherError = e;
    }
    auto thread = new Thread(&blockOnRow1);
    thread.start();
    Thread.sleep(500.msecs); // other now waits for row 1
    Exception victimError;
    try
        sv.executeUpdate("UPDATE " ~ table ~ " SET v = 1 WHERE id = 2");
    catch (Exception e)
        victimError = e;
    thread.join();
    assert(otherError is null, otherError.msg);
    return victimError;
}

/// After `conn` (SQL Server, auto-commit off) did work and became a deadlock victim, the server has rolled the work
/// back: statements and commit() must refuse until rollback() (#241). `url` opens the other connection.
void checkCommitAfterDeadlock(Connection conn, string url) {
    import std.algorithm.searching : canFind;
    import std.exception : assertThrown;
    import ddbc.core : ResultSet, SQLException;

    Statement setup = conn.createStatement();
    scope (exit)
        setup.close();
    setup.executeUpdate("DROP TABLE IF EXISTS deadlock_test");
    setup.executeUpdate("CREATE TABLE deadlock_test (id INT PRIMARY KEY, v INT)");
    setup.executeUpdate("INSERT INTO deadlock_test VALUES (1, 0), (2, 0), (3, 0)");
    void cleanup() {
        try {
            if (!conn.getAutoCommit())
                conn.rollback();
            conn.setAutoCommit(true);
            setup.executeUpdate("DROP TABLE IF EXISTS deadlock_test");
        } catch (Exception e) {
            // don't hide the assertion that failed
        }
    }
    scope (exit)
        cleanup();
    Connection other = createConnection(url);
    scope (exit)
        other.close();
    conn.setAutoCommit(false);
    other.setAutoCommit(false);
    Statement stmt = conn.createStatement();
    scope (exit)
        stmt.close();
    stmt.executeUpdate("UPDATE deadlock_test SET v = 9 WHERE id = 3"); // work before the deadlock
    Exception e = provokeSqlServerDeadlock(conn, other, "deadlock_test");
    assert(e !is null && e.msg.canFind("deadlock"), e is null ? "no deadlock" : e.msg);
    checkSqlError(e, "40001", 1205, SQLErrorKind.transactionRollback); // #246
    other.rollback();
    other.setAutoCommit(true);
    assertThrown!SQLException(stmt.executeUpdate("UPDATE deadlock_test SET v = 8 WHERE id = 3"));
    assertThrown!SQLException(conn.commit());
    assertThrown!SQLException(conn.setAutoCommit(true));
    conn.rollback();
    stmt.executeUpdate("UPDATE deadlock_test SET v = 7 WHERE id = 3");
    conn.rollback(); // still in a transaction: undoes it
    conn.setAutoCommit(true);
    ResultSet rs = stmt.executeQuery("SELECT v FROM deadlock_test WHERE id = 3");
    assert(rs.next() && rs.getInt(1) == 0, "work after the deadlock was committed");
    rs.close();
}

/// Whether another thread can run `sql` on `conn` within `seconds`: false when the connection lock was left held
/// (#242). Errors from the statement count as usable: this checks the lock only. A false result can also mean the
/// thread is stuck elsewhere (e.g. a blocked socket read), not only on the lock. The thread is a daemon, so a blocked
/// one doesn't keep the test program alive; but it stays attached to `conn`, so after a false result don't use `conn`
/// in later tests.
bool usableFromAnotherThread(Connection conn, string sql, int seconds = 10) {
    import core.atomic : atomicLoad, atomicStore;
    import core.thread : Thread;
    import core.time : msecs;

    shared bool done;
    void run() {
        try {
            Statement stmt = conn.createStatement();
            scope (exit)
                stmt.close();
            stmt.executeQuery(sql).close();
        } catch (Exception e) {
        }
        atomicStore(done, true);
    }

    auto thread = new Thread(&run);
    thread.isDaemon = true;
    thread.start();
    foreach (i; 0 .. seconds * 20) {
        if (atomicLoad(done)) {
            thread.join();
            return true;
        }
        Thread.sleep(50.msecs);
    }
    return false;
}

/// A connection returned to the pool with a transaction started in SQL while auto-commit is on (`begin`: `BEGIN`,
/// `START TRANSACTION`, ...) doesn't pass it on (#245): its next user finds the work rolled back. With `failing` (a
/// statement that fails), the same after an error inside the transaction: the next user's statements work.
void checkPoolEndsSqlTransaction(string url, string begin, string failing = null) {
    import ddbc.common : ConnectionPoolDataSourceImpl, createConnectionPool;
    import ddbc.core : ResultSet;

    auto pool = cast(ConnectionPoolDataSourceImpl) createConnectionPool(url, null, 1);
    scope (exit)
        pool.close();
    void run(string sql) {
        Connection c = pool.getConnection();
        scope (exit)
            c.close();
        Statement s = c.createStatement();
        scope (exit)
            s.close();
        s.executeUpdate(sql);
    }
    run("DROP TABLE IF EXISTS pool_reset_test");
    run("CREATE TABLE pool_reset_test (name VARCHAR(20))");
    scope (exit)
        run("DROP TABLE IF EXISTS pool_reset_test");
    int pooledRows() {
        Connection c = pool.getConnection(); // the same connection: the pool holds one
        scope (exit)
            c.close();
        assert(c.getAutoCommit());
        Statement s = c.createStatement();
        scope (exit)
            s.close();
        ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM pool_reset_test");
        scope (exit)
            rs.close();
        assert(rs.next());
        return rs.getInt(1);
    }

    {
        Connection c = pool.getConnection();
        scope (exit)
            c.close(); // back to the pool with the transaction open
        Statement s = c.createStatement();
        scope (exit)
            s.close();
        s.executeUpdate(begin);
        s.executeUpdate("INSERT INTO pool_reset_test (name) VALUES ('pooled')");
    }
    assert(pooledRows() == 0, "the next user of the pooled connection inherited its transaction");

    if (failing.length) {
        {
            Connection c = pool.getConnection();
            scope (exit)
                c.close(); // back to the pool with the failed transaction
            Statement s = c.createStatement();
            scope (exit)
                s.close();
            s.executeUpdate(begin);
            s.executeUpdate("INSERT INTO pool_reset_test (name) VALUES ('pooled')");
            try
                s.executeUpdate(failing);
            catch (Exception e) {
            }
        }
        assert(pooledRows() == 0, "the next user of the pooled connection inherited its failed transaction");
    }
}

/// After the server ends `victim`'s session (`kill` does that, from another connection), the next call on `victim`
/// fails and `isClosed()` is true (#248); `rollback()` (with `transactions`) and `close()` still work: the session and
/// its transaction are gone, and the original error isn't replaced (#246). `probe` is a query giving one row.
void checkClosedByServer(Connection victim, void delegate() kill, string probe, bool transactions = true) {
    import std.exception : assertThrown;
    import ddbc.core : SQLNonTransientConnectionException;

    assert(!victim.isClosed());
    kill();
    // the class generic code can act on (#246); createStatement() already refuses a connection known to be closed
    assertThrown!SQLNonTransientConnectionException(victim.createStatement().executeQuery(probe).next());
    assert(victim.isClosed(), "isClosed() is false after the server closed the connection");
    if (transactions)
        victim.rollback();
    victim.close();
}

/// An error in the middle of a result set (#244): `next()` throws it after the rows before it, and the connection is
/// free again: `rollback()` works, a new statement runs on the same connection, and `isValid()` is true. Then the same
/// error met while another statement reads the rest of the rows ahead: that statement runs, and the result set's
/// `next()` throws the error after the rows read. `failing` gives `rowsBefore` rows, then an error (-1: any number,
/// at least 1); `probe` gives one row; `transactions`: the server has them.
void checkErrorInResultSet(Connection conn, string failing, string probe, int rowsBefore, bool transactions = true) {
    import std.conv : to;
    import std.exception : assertThrown;
    import ddbc.core : ConnectionValidator, ResultSet, SQLException;

    Statement stmt = conn.createStatement();
    scope (exit)
        stmt.close();
    Statement other = conn.createStatement();
    scope (exit)
        other.close();
    void probeWorks() {
        ResultSet p = other.executeQuery(probe);
        assert(p.next(), "the connection doesn't work after the error");
        p.close();
    }
    void checkRows(int rows) {
        if (rowsBefore >= 0)
            assert(rows == rowsBefore, "rows before the error: " ~ rows.to!string);
        else
            assert(rows >= 1, "no rows before the error");
    }

    // the result set meets the error itself
    if (transactions)
        conn.setAutoCommit(false);
    ResultSet rs = stmt.executeQuery(failing);
    int rows;
    assertThrown!SQLException({ while (rs.next()) rows++; }());
    checkRows(rows);
    assert(!rs.next(), "next() after the error");
    if (transactions) {
        conn.rollback();
        conn.setAutoCommit(true);
    }
    probeWorks();
    if (auto v = cast(ConnectionValidator) conn)
        assert(v.isValid(), "the connection is not valid after the error");
    rs.close();

    // another statement reads the rest of the rows ahead and meets the error: it runs, the reader gets the error
    rs = stmt.executeQuery(failing);
    assert(rs.next());
    probeWorks();
    rows = 1;
    assertThrown!SQLException({ while (rs.next()) rows++; }());
    checkRows(rows);
    assert(!rs.next(), "next() after the error");
    rs.close();
    probeWorks();
}

/**
 * Checks an error's class, SQLSTATE and error code (#246): `sqlState` null means none, `errorCode` -1 means any
 * (the message is in the assertion's text).
 */
void checkSqlError(Exception e, string sqlState, int errorCode, SQLErrorKind kind) {
    import std.conv : to;
    import ddbc.core : SQLException, SQLNonTransientConnectionException, SQLTimeoutException,
        SQLTransactionRollbackException;

    assert(e !is null, "no error");
    auto sql = cast(SQLException) e;
    assert(sql !is null, "not an SQLException: " ~ typeid(e).name ~ ": " ~ e.msg);
    const what = typeid(e).name ~ " (SQLSTATE " ~ sql.getSQLState() ~ ", code " ~ sql.getErrorCode().to!string
        ~ "): " ~ e.msg;
    final switch (kind) {
    case SQLErrorKind.other:
        assert(typeid(e) == typeid(SQLException), "expected a plain SQLException: " ~ what);
        break;
    case SQLErrorKind.transactionRollback:
        assert(cast(SQLTransactionRollbackException) e, "expected SQLTransactionRollbackException: " ~ what);
        break;
    case SQLErrorKind.timeout:
        assert(cast(SQLTimeoutException) e, "expected SQLTimeoutException: " ~ what);
        break;
    case SQLErrorKind.connection:
        assert(cast(SQLNonTransientConnectionException) e, "expected SQLNonTransientConnectionException: " ~ what);
        break;
    }
    assert(sql.getSQLState() == sqlState, "SQLSTATE " ~ sql.getSQLState() ~ ", expected " ~ sqlState ~ ": " ~ what);
    assert(errorCode < 0 || sql.getErrorCode() == errorCode, "error code: " ~ what);
}

/**
 * A deadlock (#246): two connections from `url`, auto-commit off, update rows 1 and 2 of `table` (columns `id`,
 * `v`) in opposite order; the second one waits in a thread. The database aborts one of them with an
 * `SQLTransactionRollbackException` of `sqlState` and `errorCode`; the other then goes on (the aborted side rolls
 * back at once: Oracle's ORA-00060 rolls back only the statement, so the locks stay until then).
 */
void checkDeadlock(string url, string table, string sqlState, int errorCode) {
    import core.thread : Thread;
    import core.time : msecs;

    Connection a = createConnection(url);
    scope (exit)
        a.close();
    Connection b = createConnection(url);
    scope (exit)
        b.close();
    a.setAutoCommit(false);
    b.setAutoCommit(false);
    Statement sa = a.createStatement();
    scope (exit)
        sa.close();
    Statement sb = b.createStatement();
    scope (exit)
        sb.close();
    sa.executeUpdate("UPDATE " ~ table ~ " SET v = 1 WHERE id = 1");
    sb.executeUpdate("UPDATE " ~ table ~ " SET v = 2 WHERE id = 2");
    Exception errorA, errorB;
    void waitForRow1() {
        try
            sb.executeUpdate("UPDATE " ~ table ~ " SET v = 2 WHERE id = 1");
        catch (Exception e) {
            errorB = e;
            try
                b.rollback();
            catch (Exception) {
            }
        }
    }
    auto thread = new Thread(&waitForRow1);
    thread.start();
    Thread.sleep(500.msecs); // b now waits for row 1
    try
        sa.executeUpdate("UPDATE " ~ table ~ " SET v = 1 WHERE id = 2");
    catch (Exception e) {
        errorA = e;
        a.rollback();
    }
    thread.join();
    assert((errorA is null) != (errorB is null), errorA is null && errorB is null ? "no deadlock"
        : "both failed: " ~ errorA.msg ~ " / " ~ errorB.msg);
    checkSqlError(errorA !is null ? errorA : errorB, sqlState, errorCode, SQLErrorKind.transactionRollback);
    a.rollback();
    b.rollback();
}

/**
 * A lock wait that runs out (#246): a second connection from `url` holds a row lock on row 1 of `table` (columns
 * `id`, `v`); a third runs `prepare` (setting a short lock timeout; may be null), then `blocked`, which waits for
 * that lock and fails with an `SQLTimeoutException` (or the class of `kind`) of `sqlState` and `errorCode`. The
 * connection works afterwards.
 */
void checkLockTimeout(string url, string table, string prepare, string blocked, string sqlState, int errorCode,
        SQLErrorKind kind = SQLErrorKind.timeout) {
    import ddbc.core : ResultSet;

    Connection holder = createConnection(url);
    scope (exit)
        holder.close();
    holder.setAutoCommit(false);
    Statement sh = holder.createStatement();
    scope (exit)
        sh.close();
    sh.executeUpdate("UPDATE " ~ table ~ " SET v = 5 WHERE id = 1");
    Connection waiter = createConnection(url);
    scope (exit)
        waiter.close();
    Statement sw = waiter.createStatement();
    scope (exit)
        sw.close();
    if (prepare.length)
        sw.executeUpdate(prepare);
    Exception error;
    try
        sw.executeUpdate(blocked);
    catch (Exception e)
        error = e;
    holder.rollback();
    checkSqlError(error, sqlState, errorCode, kind);
    if (!waiter.getAutoCommit())
        waiter.rollback();
    ResultSet rs = sw.executeQuery("SELECT v FROM " ~ table ~ " WHERE id = 1");
    assert(rs.next() && rs.getInt(1) == 0, "the connection doesn't work after the lock timeout");
    rs.close();
}

/**
 * `Statement.cancel()` and the query timeout (#247), on a statement and on a prepared statement: `slow` is a query
 * that runs for several seconds. An idle cancel does nothing; a cancel from another thread stops `slow` with a plain
 * `SQLException` of SQLSTATE 57014 (`canCancel` false: `cancel()` throws `SQLFeatureNotSupportedException`); a
 * query timeout of 1 second stops it with an `SQLTimeoutException` of `timeoutState` ("*": any SQLSTATE). The
 * connection works after each (`probe` gives one row).
 */
/// `clearTimeout`: a statement that clears the session's own statement timeout (PGSQL, MySQL): the driver must still
/// apply the query timeout after it.
void checkCancelAndTimeout(Connection conn, string slow, string probe, bool canCancel = true,
        string timeoutState = "HYT00", string clearTimeout = null) {
    import core.thread : Thread;
    import core.time : MonoTime, msecs, seconds;
    import std.exception : assertThrown, collectException;
    import ddbc.core : PreparedStatement, ResultSet, SQLException, SQLFeatureNotSupportedException;

    Statement stmt = conn.createStatement();
    scope (exit)
        stmt.close();
    void probeWorks(string after) {
        ResultSet p = stmt.executeQuery(probe);
        assert(p.next(), "the connection doesn't work after " ~ after);
        p.close();
    }
    void readAll(ResultSet rs) {
        while (rs.next()) {
        }
        rs.close();
    }
    void checkTimeout(Exception e, MonoTime start, string what) {
        assert(MonoTime.currTime - start < 5.seconds, "the timeout took too long: " ~ what);
        checkSqlError(e, timeoutState == "*" ? (cast(SQLException) e is null ? null
            : (cast(SQLException) e).getSQLState()) : timeoutState, -1, SQLErrorKind.timeout);
        probeWorks("a timeout: " ~ what);
    }

    assert(stmt.getQueryTimeout() == 0);
    assertThrown!SQLException(stmt.setQueryTimeout(-1));
    if (canCancel) {
        stmt.cancel(); // nothing runs: nothing happens
        probeWorks("an idle cancel");
        void cancelSoon() {
            Thread.sleep(300.msecs);
            stmt.cancel();
        }
        auto canceller = new Thread(&cancelSoon);
        const start = MonoTime.currTime;
        canceller.start();
        auto e = collectException(readAll(stmt.executeQuery(slow)));
        canceller.join();
        assert(MonoTime.currTime - start < 4.seconds, "the cancel took too long");
        checkSqlError(e, "57014", -1, SQLErrorKind.other);
        probeWorks("a cancel");
    } else
        assertThrown!SQLFeatureNotSupportedException(stmt.cancel());

    stmt.setQueryTimeout(1);
    assert(stmt.getQueryTimeout() == 1);
    auto start = MonoTime.currTime;
    checkTimeout(collectException(readAll(stmt.executeQuery(slow))), start, "statement");
    stmt.setQueryTimeout(0);
    probeWorks("the timeout was reset");

    PreparedStatement ps = conn.prepareStatement(slow);
    scope (exit)
        ps.close();
    ps.setQueryTimeout(1);
    start = MonoTime.currTime;
    checkTimeout(collectException(readAll(ps.executeQuery())), start, "prepared statement");

    if (clearTimeout !is null) {
        stmt.setQueryTimeout(1);
        probeWorks("a query timeout"); // the driver sets the session's timeout
        stmt.executeUpdate(clearTimeout); // the statement's own setting replaces it
        start = MonoTime.currTime;
        checkTimeout(collectException(readAll(stmt.executeQuery(slow))), start, "after a statement set the timeout");
        stmt.setQueryTimeout(0);
        probeWorks("the timeout was reset again");
    }
}
