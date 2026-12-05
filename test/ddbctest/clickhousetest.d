module ddbc.clickhousetest;

import std.conv : to;
import std.datetime : Date, DateTime, TimeOfDay;
import std.datetime.systime : SysTime;
import std.datetime.timezone : UTC;
import std.format;
import std.process: environment;
import std.exception : assertThrown;
import std.variant;

import dunit;
import ddbc.test.common : DdbcTestFixture, checkClosedByServer, checkDecimalRoundTrip, checkErrorInResultSet;
import ddbc.core : Connection, PreparedStatement, ResultSet, ResultSetMetaData, SqlType, SQLException, Statement,
    TransactionIsolation;

version(USE_CLICKHOUSE) {

    pragma(msg, "DDBC test will run ClickHouse tests");

    /// Connection string for the test server; CLICKHOUSE_PORT selects the native port (default 9000),
    /// and CLICKHOUSE_PARAMS adds parameters, e.g. ",secure=true,tls_ca_file=/path/ca.pem" for TLS.
    string clickHouseUrl() {
        return "ddbc:clickhouse://localhost:%s/default?user=default%s".format(environment.get("CLICKHOUSE_PORT", "9000"),
                environment.get("CLICKHOUSE_PARAMS", ""));
    }

    // Exact decimals: https://github.com/buggins/ddbc/issues/158
    class ClickHouseDecimalTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                clickHouseUrl(),
                "CREATE TEMPORARY TABLE ddbc_decimal (id UInt32, amount Nullable(Decimal(30, 4)), "
                    ~ "missing Nullable(Decimal(30, 4))) ENGINE = Memory",
                "DROP TEMPORARY TABLE IF EXISTS ddbc_decimal"
            );
        }

        @Test // https://github.com/buggins/ddbc/issues/239
        public void testBytesNullAndEmpty() {
            import ddbc.test.common : checkBytesNullAndEmpty;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_bytes");
            stmt.executeUpdate("CREATE TABLE ddbc_bytes (id Int32, b Nullable(String)) ENGINE = MergeTree ORDER BY id");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_bytes");
            checkBytesNullAndEmpty(conn, "ddbc_bytes");
        }

        @Test
        public void testDecimalRoundTrip() {
            checkDecimalRoundTrip(conn, "ddbc_decimal", true,
                    ["12.3400", "-0.0005", "123456789012345678901234.5678", "0.0000"]);
        }

        @Test
        public void testDecimalFromOtherColumns() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            auto rs = stmt.executeQuery("SELECT toDecimal64('1.50', 2) AS d, 42 AS i, '7.25' AS s");
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertEquals("1.50", rs.getDecimal(1).toFixedString()); // the column's scale
            assertEquals("42", rs.getDecimal(2).toString());
            assertEquals("7.25", rs.getDecimal(3).toString());
        }
    }

    class ClickHouseTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                clickHouseUrl(),
                "CREATE TEMPORARY TABLE ddbc_ch_test (id UInt32, name String, score Nullable(Float64), "
                    ~ "created DateTime64(3, 'UTC'), day Date, flag Bool) ENGINE = Memory",
                "DROP TEMPORARY TABLE IF EXISTS ddbc_ch_test"
            );
        }

        @Test // https://github.com/buggins/ddbc/issues/220
        public void testPodsRanges() {
            import ddbc.test.common : checkPodsRanges;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS pods_item");
            stmt.executeUpdate("CREATE TABLE pods_item (id Int64, name String) ENGINE = MergeTree ORDER BY id");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS pods_item");
            stmt.executeUpdate("INSERT INTO pods_item VALUES (1, 'a')");
            stmt.executeUpdate("INSERT INTO pods_item VALUES (2, 'b')");
            stmt.executeUpdate("INSERT INTO pods_item VALUES (3, 'c')");
            checkPodsRanges(conn);
        }

        @Test // https://github.com/buggins/ddbc/issues/215
        public void testBareUrlItem() {
            checkBareUrlItem();
        }

        @Test // https://github.com/buggins/ddbc/issues/229
        public void testNullVariants() {
            import ddbc.test.common : checkNullVariants;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_nulls");
            stmt.executeUpdate("CREATE TABLE ddbc_nulls (id Int32, n Nullable(Int64), s Nullable(String)) ENGINE = MergeTree ORDER BY id");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_nulls");
            checkNullVariants(conn, "ddbc_nulls");
        }

        @Test // https://github.com/buggins/ddbc/issues/238
        public void testQualifiedVariants() {
            import ddbc.test.common : checkQualifiedVariants;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_qualified");
            stmt.executeUpdate("CREATE TABLE ddbc_qualified (id Int32, n Int64, d Date, dt DateTime, s String, b String) ENGINE = MergeTree ORDER BY id");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_qualified");
            checkQualifiedVariants(conn, "ddbc_qualified");
        }

        /// Errors carry the exception code, and a class generic code can act on (#246): `max_execution_time` running
        /// out is an `SQLTimeoutException`.
        @Test
        public void testErrorClasses() {
            import std.exception : collectException;
            import ddbc.core : SQLErrorKind;
            import ddbc.test.common : checkSqlError;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            checkSqlError(collectException(stmt.executeQuery("SELECT count() FROM system.numbers "
                ~ "SETTINGS max_execution_time = 1").next()), "HYT00", 159, SQLErrorKind.timeout);
            checkSqlError(collectException(stmt.executeQuery("SELECT * FROM no_such_table").next()), null, 60,
                SQLErrorKind.other);
            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT 1");
            assert(rs.next() && rs.getInt(1) == 1, "the connection doesn't work after the errors");
        }

        /// Statement.cancel() and the query timeout (#247).
        @Test
        public void testCancelAndTimeout() {
            import ddbc.test.common : checkCancelAndTimeout;

            checkCancelAndTimeout(conn, "SELECT sum(number) FROM numbers(100000000000)", "SELECT 1");
        }

        /// `isClosed()` after the connection broke underneath the driver (#248); ClickHouse can't kill a session,
        /// so the native connection is closed directly.
        @Test
        public void testClosedByServer() {
            import ddbc.common : createConnection;
            import ddbc.drivers.clickhouseddbc : ClickHouseConnection;

            Connection victim = createConnection(clickHouseUrl());
            scope(failure) victim.close();
            void kill() {
                (cast(ClickHouseConnection) victim).getNativeConnection().close();
            }
            checkClosedByServer(victim, &kill, "SELECT 1", false);
        }

        /// An error in a later block of a result set leaves the connection usable (#244).
        @Test
        public void testErrorInResultSet() {
            // one row per block; how many reach the client before the error depends on the server
            checkErrorInResultSet(conn, "SELECT number FROM numbers(1000) WHERE throwIf(number = 500) = 0 "
                ~ "SETTINGS max_block_size = 1, max_threads = 1", "SELECT 1", -1, false);
        }

        @Test
        public void testRawSqlStatements() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            int inserted = stmt.executeUpdate("INSERT INTO ddbc_ch_test VALUES "
                ~ "(1, 'Apple', 1.5, '2025-10-29 12:34:56.789', '2025-10-29', true), "
                ~ "(2, 'Orange', NULL, '2025-10-30 00:00:00', '2025-10-30', false)");
            assertEquals(2, inserted);

            Variant id;
            assertEquals(1, stmt.executeUpdate("INSERT INTO ddbc_ch_test VALUES (3, 'Kiwi', 3, now64(), today(), true)", id));
            assertFalse(id.hasValue); // no auto-increment keys in ClickHouse

            ResultSet rs = stmt.executeQuery("SELECT id, name, score, created, day, flag FROM ddbc_ch_test ORDER BY id");
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(6, meta.getColumnCount());
            assertEquals("name", meta.getColumnName(2));
            assertEquals("Nullable(Float64)", meta.getColumnTypeName(3));
            assertEquals(cast(int) SqlType.INTEGER, meta.getColumnType(1));
            assertEquals(cast(int) SqlType.DATETIME, meta.getColumnType(4));
            assertEquals(1, meta.isNullable(3));
            assertEquals(0, meta.isNullable(1));

            assertTrue(rs.next());
            assertTrue(rs.isFirst());
            assertEquals(1, rs.getInt(1));
            assertEquals(1L, rs.getLong("id"));
            assertEquals("Apple", rs.getString(2));
            assertEquals(1.5, rs.getDouble(3));
            assertFalse(rs.wasNull());
            assertEquals(SysTime(DateTime(2025, 10, 29, 12, 34, 56), UTC()) + 789.msecs, rs.getSysTime(4));
            assertEquals(DateTime(2025, 10, 29, 12, 34, 56), rs.getDateTime(4));
            assertEquals(Date(2025, 10, 29), rs.getDate(5));
            assertTrue(rs.getBoolean(6));

            assertTrue(rs.next());
            assertEquals("Orange", rs.getString("name"));
            assertEquals(0.0, rs.getDouble(3));
            assertTrue(rs.wasNull());
            assertTrue(rs.isNull(3));
            assertFalse(rs.getVariant(3).hasValue);
            assertFalse(rs.getBoolean(6));
            assertEquals(2, rs.getRow());

            assertTrue(rs.next());
            assertTrue(rs.isLast());
            assertFalse(rs.next());
            rs.close();
        }

        @Test
        public void testPreparedStatements() {
            PreparedStatement insert = conn.prepareStatement("INSERT INTO ddbc_ch_test VALUES (?, ?, ?, ?, ?, ?)");
            scope(exit) insert.close();
            assertEquals(6, insert.getParameterMetaData().getParameterCount());

            const created = SysTime(DateTime(2025, 10, 29, 12, 0, 0), UTC()) + 250.msecs;
            insert.setUint(1, 10);
            insert.setString(2, "it's a \"test\" ?");
            insert.setDouble(3, 0.1);
            insert.setSysTime(4, created);
            insert.setDate(5, Date(2025, 10, 29));
            insert.setBoolean(6, true);
            assertEquals(1, insert.executeUpdate());

            insert.clearParameters();
            insert.setInt(1, 11);
            insert.setVariant(2, Variant("second"));
            insert.setNull(3, SqlType.DOUBLE);
            insert.setDateTime(4, DateTime(2025, 10, 29, 13, 0, 0));
            insert.setDate(5, Date(2025, 10, 30));
            insert.setBoolean(6, false);
            assertEquals(1, insert.executeUpdate());

            PreparedStatement select = conn.prepareStatement(
                "SELECT name, score, created FROM ddbc_ch_test WHERE id >= ? AND name != ? ORDER BY id");
            scope(exit) select.close();
            select.setLong(1, 10);
            select.setString(2, "nobody");
            ResultSet rs = select.executeQuery();
            assertEquals(3, select.getMetaData().getColumnCount());
            assertTrue(rs.next());
            assertEquals("it's a \"test\" ?", rs.getString(1));
            assertEquals(0.1, rs.getDouble(2));
            assertEquals(created, rs.getSysTime(3));
            assertTrue(rs.next());
            assertEquals("second", rs.getString(1));
            rs.getDouble(2);
            assertTrue(rs.wasNull());
            assertFalse(rs.next());

            // A missing parameter is reported before anything is sent
            select.clearParameters();
            select.setLong(1, 10);
            assertThrown!SQLException(select.executeQuery());
        }

        @Test
        public void testStreamingResultWithNestedQuery() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ResultSet rs = stmt.executeQuery("SELECT number FROM numbers(200000)");
            ulong count, sum;
            while (rs.next()) {
                const n = rs.getUlong(1);
                if (count == 1000) {
                    // Another statement while the result is open: the rest is buffered, not lost
                    Statement other = conn.createStatement();
                    scope(exit) other.close();
                    ResultSet one = other.executeQuery("SELECT 42 AS answer");
                    assertTrue(one.next());
                    assertEquals(42, one.getInt(1));
                    one.close();
                }
                count++;
                sum += n;
            }
            assertEquals(200000UL, count);
            assertEquals(200000UL * 199999 / 2, sum);
        }

        @Test
        public void testExtendedTypes() {
            // Types added in clickhoused 0.3: values as text, and their metadata
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ResultSet rs = stmt.executeQuery("SELECT toDecimal64('-1.50', 3) AS d, "
                ~ "CAST('x' AS LowCardinality(Nullable(String))) AS s, toInt128(-2) AS i, [1, 2] AS a, "
                ~ "map('k', 1) AS m, tuple(1, 'a') AS t, toIPv4('1.2.3.4') AS ip");
            scope(exit) rs.close();
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(cast(int) SqlType.DECIMAL, meta.getColumnType(1));
            assertEquals(18, meta.getPrecision(1));
            assertEquals(3, meta.getScale(1));
            assertEquals(cast(int) SqlType.VARCHAR, meta.getColumnType(2));
            assertEquals(1, meta.isNullable(2));
            assertEquals(cast(int) SqlType.NUMERIC, meta.getColumnType(3));
            assertEquals(cast(int) SqlType.OTHER, meta.getColumnType(4));

            assertTrue(rs.next());
            assertEquals("-1.5", rs.getString(1));
            assertEquals(-1.5, rs.getDouble(1));
            assertEquals("x", rs.getString(2));
            assertEquals(-2L, rs.getLong(3));
            assertEquals("[1,2]", rs.getString(4));
            assertEquals("{'k':1}", rs.getString(5));
            assertEquals("(1,'a')", rs.getString(6));
            assertEquals("1.2.3.4", rs.getString(7));
            assertFalse(rs.next());
        }

        /// Whether the server knows the data type `name` (BFloat16 and Time are newer than some supported servers).
        private bool hasType(string name) {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ResultSet rs = stmt.executeQuery("SELECT count() FROM system.data_type_families WHERE name = '" ~ name ~ "'");
            scope(exit) rs.close();
            return rs.next() && rs.getLong(1) > 0;
        }

        @Test
        public void testTypesOfClickhoused04() {
            // Types added in clickhoused 0.4: geo types, BFloat16, Time and Time64
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            {
                ResultSet rs = stmt.executeQuery("SELECT CAST((1.5, -2) AS Point) AS p, toFloat32(9999220736) AS f");
                scope(exit) rs.close();
                assertEquals(cast(int) SqlType.OTHER, rs.getMetaData().getColumnType(1));
                assertTrue(rs.next());
                assertEquals("(1.5,-2)", rs.getString(1));
                assertEquals("9999221000", rs.getString(2)); // exact float text
            }
            if (hasType("BFloat16")) {
                ResultSet rs = stmt.executeQuery("SELECT toBFloat16(0.1) AS b");
                scope(exit) rs.close();
                assertEquals(cast(int) SqlType.FLOAT, rs.getMetaData().getColumnType(1));
                assertTrue(rs.next());
                assertEquals("0.099609375", rs.getString(1));
                assertEquals(0.099609375, rs.getDouble(1));
            }
            if (hasType("Time")) {
                stmt.executeUpdate("SET enable_time_time64_type = 1"); // off by default before ClickHouse 25.12
                ResultSet rs = stmt.executeQuery("SELECT CAST('09:30:00' AS Time) AS t, "
                    ~ "CAST('-01:00:00.5' AS Time64(3)) AS t3, CAST(NULL AS Nullable(Time)) AS n");
                scope(exit) rs.close();
                ResultSetMetaData meta = rs.getMetaData();
                assertEquals(cast(int) SqlType.TIME, meta.getColumnType(1));
                assertEquals(cast(int) SqlType.TIME, meta.getColumnType(2));
                assertEquals(3, meta.getScale(2));
                assertTrue(rs.next());
                assertEquals(TimeOfDay(9, 30, 0), rs.getTime(1));
                assertEquals("09:30:00", rs.getString(1));
                assertEquals(34_200L, rs.getLong(1));
                assertEquals("-01:00:00.500", rs.getString(2));
                assertThrown!SQLException(rs.getTime(2)); // negative: not a time of day
                assertEquals(TimeOfDay.init, rs.getTime(3));
                assertTrue(rs.wasNull());
            }
        }

        @Test
        public void testTimeOfDayAsText() {
            // A time of day stored as String (ClickHouse before 25.6 has no Time type) reads back with getTime
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ResultSet rs = stmt.executeQuery("SELECT '09:30:05' AS s, toFixedString('23:59:59', 8) AS f, "
                ~ "CAST(NULL AS Nullable(String)) AS n, 'noon' AS bad, '24:00:00' AS late, "
                ~ "toLowCardinality('12:00:01') AS lc, CAST('06:07:08' AS Nullable(String)) AS nn, "
                ~ "toFixedString('01:02:03', 10) AS padded, '09:30:05.250' AS frac, ' 09:30:05' AS spaced, "
                ~ "unhex('FF3A30303A3030') AS invalid");
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertEquals(TimeOfDay(9, 30, 5), rs.getTime(1));
            assertEquals(TimeOfDay(23, 59, 59), rs.getTime(2));
            assertEquals(TimeOfDay.init, rs.getTime(3));
            assertTrue(rs.wasNull());
            assertThrown!SQLException(rs.getTime(4));
            assertThrown!SQLException(rs.getTime(5));
            assertEquals(TimeOfDay(12, 0, 1), rs.getTime(6));
            assertEquals(TimeOfDay(6, 7, 8), rs.getTime(7));
            assertFalse(rs.wasNull());
            assertEquals(TimeOfDay(1, 2, 3), rs.getTime(8)); // the zero padding is not part of the text
            assertEquals(TimeOfDay(9, 30, 5), rs.getTime(9)); // fractional seconds are dropped
            assertThrown!SQLException(rs.getTime(10));
            assertThrown!SQLException(rs.getTime(11)); // not valid UTF-8: still an SQLException

            // the round trip through a parameter, as setTime binds it
            PreparedStatement ps = conn.prepareStatement("SELECT ? AS t");
            scope(exit) ps.close();
            ps.setTime(1, TimeOfDay(7, 5, 0));
            ResultSet rs2 = ps.executeQuery();
            scope(exit) rs2.close();
            assertTrue(rs2.next());
            assertEquals(TimeOfDay(7, 5, 0), rs2.getTime(1));
        }

        @Test
        public void testDateRange() {
            // Dates and times are sent as Date32 and DateTime64: 1900 to 2299, not DateTime's 1970 to 2106
            PreparedStatement ps = conn.prepareStatement("SELECT ? AS dt, ? AS d, ? AS st");
            scope(exit) ps.close();
            ps.setDateTime(1, DateTime(1960, 5, 1, 10, 0, 0));
            ps.setDate(2, Date(1900, 1, 1));
            ps.setSysTime(3, SysTime(DateTime(2299, 12, 31, 23, 59, 59), UTC()));
            ResultSet rs = ps.executeQuery();
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertEquals(DateTime(1960, 5, 1, 10, 0, 0), rs.getDateTime(1));
            assertEquals(Date(1900, 1, 1), rs.getDate(2));
            assertEquals(SysTime(DateTime(2299, 12, 31, 23, 59, 59), UTC()), rs.getSysTime(3));

            // the server would clamp values outside the range: they are rejected
            assertThrown!SQLException(ps.setDateTime(1, DateTime.init)); // year 1
            assertThrown!SQLException(ps.setDate(2, Date(1899, 12, 31)));
            assertThrown!SQLException(ps.setSysTime(3, SysTime(DateTime(2300, 1, 1), UTC())));

            // Values DateTime holds are still sent as DateTime: DateTime arithmetic works on 23.8 (no
            // DateTime - DateTime64 there) and filters on DateTime keys use the index
            PreparedStatement types = conn.prepareStatement("SELECT toTypeName(?), toInt64(now() - ?) > 0, toTypeName(?)");
            scope(exit) types.close();
            types.setDateTime(1, DateTime(2000, 1, 1, 0, 0, 0));
            types.setDateTime(2, DateTime(2000, 1, 1, 0, 0, 0));
            types.setDateTime(3, DateTime(1960, 5, 1, 10, 0, 0));
            ResultSet rt = types.executeQuery();
            scope(exit) rt.close();
            assertTrue(rt.next());
            assertEquals("DateTime", rt.getString(1));
            assertTrue(rt.getBoolean(2));
            assertEquals("DateTime64(0)", rt.getString(3));
        }

        /// Whether the server knows the setting `name` (JSON as text needs ClickHouse 24.10).
        private bool hasSetting(string name) {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ResultSet rs = stmt.executeQuery("SELECT count() FROM system.settings WHERE name = '" ~ name ~ "'");
            scope(exit) rs.close();
            return rs.next() && rs.getLong(1) > 0;
        }

        @Test
        public void testTypesOfClickhoused05() {
            // Types added in clickhoused 0.5: Variant, Dynamic and JSON, reported as OTHER and read as text
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            if (hasType("Variant")) {
                stmt.executeUpdate("SET allow_experimental_variant_type = 1"); // needed before ClickHouse 25.3
                ResultSet rs = stmt.executeQuery("SELECT arrayJoin([42::UInt64::Variant(String, UInt64), "
                    ~ "'x'::Variant(String, UInt64), NULL::Variant(String, UInt64)]) AS v");
                scope(exit) rs.close();
                assertEquals(cast(int) SqlType.OTHER, rs.getMetaData().getColumnType(1));
                assertEquals(1, rs.getMetaData().isNullable(1));
                assertTrue(rs.next());
                assertEquals("42", rs.getString(1));
                assertEquals(42L, rs.getLong(1));
                assertEquals(42UL, rs.getVariant(1).get!ulong);
                assertTrue(rs.next());
                assertEquals("x", rs.getString(1));
                assertTrue(rs.next());
                assertEquals(null, rs.getString(1));
                assertTrue(rs.wasNull());
            }
            if (hasType("Dynamic")) {
                stmt.executeUpdate("SET allow_experimental_dynamic_type = 1");
                ResultSet rs = stmt.executeQuery("SELECT [1, 2]::Array(Int64)::Dynamic AS d, 2.5::Dynamic AS f");
                scope(exit) rs.close();
                assertEquals(cast(int) SqlType.OTHER, rs.getMetaData().getColumnType(1));
                assertTrue(rs.next());
                assertEquals("[1,2]", rs.getString(1));
                assertEquals(2.5, rs.getDouble(2));
            }
            if (hasType("JSON") && hasSetting("output_format_native_write_json_as_string")) {
                stmt.executeUpdate("SET allow_experimental_json_type = 1");
                ResultSet rs = stmt.executeQuery(`SELECT '{"b":[1,2],"a":"x"}'::JSON AS j`);
                scope(exit) rs.close();
                assertEquals(cast(int) SqlType.OTHER, rs.getMetaData().getColumnType(1));
                assertTrue(rs.next());
                assertEquals(`{"a":"x","b":[1,2]}`, rs.getString(1));
            }
        }

        @Test
        public void testStringParametersAreEscaped() {
            // the server reads String parameters as escaped text; values must arrive unchanged (#233)
            PreparedStatement select = conn.prepareStatement("SELECT ?, length(?)");
            scope(exit) select.close();
            foreach (value; [`\N`, `a\tb`, `\xFF`, `C:\dir\`, "line\nnext", "tab\tcr\rnul\0end", "it's \"x\" ?", ""]) {
                select.setString(1, value);
                select.setString(2, value);
                ResultSet rs = select.executeQuery();
                scope(exit) rs.close();
                assertTrue(rs.next());
                assertEquals(value, rs.getString(1));
                assertEquals(cast(long) value.length, rs.getLong(2));
            }

            ubyte[] bytes;
            foreach (b; 0 .. 256)
                bytes ~= cast(ubyte) b;
            select.setUbytes(1, bytes);
            select.setBytes(2, cast(byte[]) bytes);
            ResultSet rs = select.executeQuery();
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertTrue(rs.getUbytes(1) == bytes);
            assertEquals(256L, rs.getLong(2));
        }

        @Test
        public void testTransactionsAreNotSupported() {
            assertTrue(conn.getAutoCommit());
            conn.setAutoCommit(true);
            conn.commit();
            assertThrown!SQLException(conn.setAutoCommit(false));
            assertThrown!SQLException(conn.rollback());
            assertEquals(TransactionIsolation.NONE, conn.getTransactionIsolation());
            assertThrown!SQLException(conn.setTransactionIsolation(TransactionIsolation.SERIALIZABLE));
        }

        @Test
        public void testCatalogAndErrors() {
            assertEquals("default", conn.getCatalog());
            conn.setCatalog("system");
            assertEquals("system", conn.getCatalog());
            conn.setCatalog("default");

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            assertThrown!SQLException(stmt.executeQuery("SELEC 1"));
            assertThrown!SQLException(stmt.executeQuery("SELECT * FROM no_such_table_for_ddbc"));
            // the connection is still usable
            ResultSet rs = stmt.executeQuery("SELECT 1");
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
        }
    }

    private import core.time : msecs;
}
