module ddbc.postgresqltest;

import std.conv : to;
import std.datetime : Date, DateTime, TimeOfDay;
import std.datetime.systime : SysTime, Clock;
import std.format;
import std.process: environment;
import std.variant;
import std.stdio;
import std.typecons : Nullable;

import dunit;
import std.exception : assertThrown, collectException;
import ddbc.test.common : DdbcTestFixture, checkDecimalRoundTrip, checkPoolEndsSqlTransaction;
import ddbc.core : Connection, PreparedStatement, Statement, SQLException, TransactionIsolation;
import ddbc.pods;

static import ddbc.core;

// The same tests run with the libpq driver (PGSQL) and the native one (PGNATIVE): postgresql:// URLs
// use the native driver when the libpq one is not compiled in.
version (USE_PGSQL)
    version = PostgresTests;
else version (USE_PGNATIVE)
    version = PostgresTests;

version(PostgresTests) {
    pragma(msg, "DDBC test will run Postgres tests");

    class PostgresTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                "ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")),
                "CREATE TABLE my_first_test (id SERIAL PRIMARY KEY, name VARCHAR(255) NOT NULL)",
                "DROP TABLE IF EXISTS my_first_test"
            );
        }

        @Test // https://github.com/buggins/ddbc/issues/220
        public void testPodsRanges() {
            import ddbc.test.common : checkPodsRanges;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS pods_item");
            stmt.executeUpdate("CREATE TABLE pods_item (id BIGINT PRIMARY KEY, name VARCHAR(10))");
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
            stmt.executeUpdate("CREATE TABLE ddbc_nulls (id INT, n BIGINT, s VARCHAR(20))");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_nulls");
            checkNullVariants(conn, "ddbc_nulls");
        }

        @Test // https://github.com/buggins/ddbc/issues/224
        public void testPodsBindValues() {
            import ddbc.test.common : checkPodsBindValues;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS pod_times");
            stmt.executeUpdate("CREATE TABLE pod_times (id SERIAL PRIMARY KEY, name VARCHAR(50) NOT NULL, created TIMESTAMP, born DATE, seen TIMESTAMP, due DATE, n INT, lvl INT)");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS pod_times");
            checkPodsBindValues(conn);
        }

        @Test // https://github.com/buggins/ddbc/issues/238
        public void testQualifiedVariants() {
            import ddbc.test.common : checkQualifiedVariants;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_qualified");
            stmt.executeUpdate("CREATE TABLE ddbc_qualified (id INT, n BIGINT, d DATE, dt TIMESTAMP, s VARCHAR(20), b BYTEA)");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_qualified");
            checkQualifiedVariants(conn, "ddbc_qualified");
        }

        /// Drivers can be looked up and created from several threads at once (the driver registry is locked, #269).
        /// The URL picks the driver this build has: the libpq one when it is compiled in. (libpq's first load isn't
        /// covered: the fixture's connection has loaded it before the test runs.)
        @Test
        public void testDriversFromThreads() {
            import core.thread : ThreadGroup;
            import ddbc.common : DriverFactory;
            import ddbc.core : Driver;

            auto group = new ThreadGroup;
            foreach (n; 0 .. 4)
                group.create({
                    foreach (i; 0 .. 50) {
                        Driver d = DriverFactory.createDriverForURL("ddbc:postgresql://localhost/testdb");
                        version (USE_PGSQL) {
                            import ddbc.drivers.pgsqlddbc : PGSQLDriver;
                            assert(cast(PGSQLDriver) d !is null, typeid(d).name);
                        } else {
                            import ddbc.drivers.pgnativeddbc : PGNativeDriver;
                            assert(cast(PGNativeDriver) d !is null, typeid(d).name);
                        }
                    }
                });
            group.joinAll();
        }

        /// Statement.cancel() and the query timeout (#247).
        @Test
        public void testCancelAndTimeout() {
            import ddbc.test.common : checkCancelAndTimeout;

            checkCancelAndTimeout(conn, "SELECT pg_sleep(5)", "SELECT 1", true, "HYT00", "SET statement_timeout = 0");
        }

        /// Errors carry the SQLSTATE and error code, and a class generic code can act on (#246).
        @Test
        public void testErrorClasses() {
            import std.exception : collectException;
            import ddbc.core : SQLErrorKind;
            import ddbc.test.common : checkDeadlock, checkLockTimeout, checkSqlError;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("DROP TABLE IF EXISTS lock_test");
            stmt.executeUpdate("CREATE TABLE lock_test (id INT PRIMARY KEY, v INT)");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS lock_test");
            stmt.executeUpdate("INSERT INTO lock_test VALUES (1, 0), (2, 0)");
            checkDeadlock("ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")), "lock_test", "40P01", 0);
            checkLockTimeout("ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")), "lock_test", "SET lock_timeout = '200ms'", "UPDATE lock_test SET v = 7 WHERE id = 1", "55P03", 0);
            checkSqlError(collectException(stmt.executeQuery("SELECT * FROM no_such_table").next()), "42P01", 0,
                SQLErrorKind.other);
        }

        /// After an error the server aborts the transaction; commit() must not report success (#241).
        @Test
        public void testCommitAfterError() {
            import std.exception : assertThrown;
            conn.setAutoCommit(false);
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Ann')");
            assertThrown!SQLException(stmt.executeQuery("SELECT 1/0"));
            assertThrown!SQLException(conn.commit());
            assertThrown!SQLException(conn.setAutoCommit(true));
            conn.rollback();
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Bob')");
            conn.rollback(); // still in a transaction: undoes it
            conn.setAutoCommit(true);
            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT count(*) FROM my_first_test");
            assert(rs.next() && rs.getInt(1) == 0, "rows were committed");
        }

        /// The pool ends a transaction started with BEGIN while auto-commit is on, also a failed one (#245).
        @Test
        public void testPoolEndsSqlTransaction() {
            checkPoolEndsSqlTransaction("ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false"
                .format(environment.get("POSTGRES_PORT", "5432")), "BEGIN", "SELECT 1/0");
        }

        /// With auto-commit off, a transaction starts with the next statement, not at commit()/rollback(): the
        /// connection doesn't sit "idle in transaction" in between (#249).
        @Test
        public void testNoIdleTransaction() {
            import ddbc.common : createConnection;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT pg_backend_pid()");
            assertTrue(rs.next());
            const pid = rs.getLong(1);
            rs.close();
            Connection other = createConnection(("ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,"
                ~ "ssl=false").format(environment.get("POSTGRES_PORT", "5432")));
            scope(exit) other.close();
            string state() {
                Statement os = other.createStatement();
                scope(exit) os.close();
                ddbc.core.ResultSet r = os.executeQuery("SELECT state FROM pg_stat_activity WHERE pid = " ~ to!string(pid));
                assertTrue(r.next());
                return r.getString(1);
            }
            conn.setAutoCommit(false);
            assertEquals("idle", state());
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Ann')");
            assertEquals("idle in transaction", state());
            conn.commit();
            assertEquals("idle", state());
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Bob')");
            conn.rollback();
            assertEquals("idle", state());
            conn.setAutoCommit(true);
            rs = stmt.executeQuery("SELECT name FROM my_first_test");
            assertTrue(rs.next());
            assertEquals("Ann", rs.getString(1));
            assertFalse(rs.next());
        }

        /// A single non-integer value doesn't break executeUpdate's insert id (#249).
        @Test
        public void testTextInsertId() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            Variant id;
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Ann') RETURNING name", id);
            assertEquals("Ann", id.get!string);
            stmt.executeUpdate("INSERT INTO my_first_test (name) VALUES ('Bob') RETURNING id", id);
            assertTrue(id.get!long > 0);
        }

        version (USE_PGSQL) {
            /// isClosed() after the server terminated the backend (#248); PGNATIVE has its own test.
            @Test
            public void testClosedByServer() {
                import ddbc.common : createConnection;

                Connection victim = createConnection(("ddbc:postgresql://localhost:%s/testdb?user=testuser,"
                    ~ "password=passw0rd,ssl=false").format(environment.get("POSTGRES_PORT", "5432")));
                scope(failure) victim.close();
                Statement vs = victim.createStatement();
                ddbc.core.ResultSet rs = vs.executeQuery("SELECT pg_backend_pid()");
                assertTrue(rs.next());
                const pid = rs.getLong(1);
                rs.close();
                Statement stmt = conn.createStatement();
                scope(exit) stmt.close();
                // waits up to 5 s until the backend has exited (PostgreSQL 14+)
                stmt.executeQuery("SELECT pg_terminate_backend(" ~ to!string(pid) ~ ", 5000)").close();
                assertFalse(victim.isClosed());
                auto e = collectException!SQLException(vs.executeQuery("SELECT 1"));
                assertTrue(e !is null);
                assertTrue(victim.isClosed());
                vs.close();
                victim.close();
            }
        }

        /// `timestamp` and `timestamptz` read with every timestamp getter (#228): a timestamp in UTC through getSysTime
        /// with its fraction, a timestamptz in UTC through the others, whatever the session's time zone.
        @Test
        public void testTimestampConversions() {
            import core.time : dur;
            import std.datetime.timezone : UTC;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            stmt.executeUpdate("SET TIME ZONE INTERVAL '+05:00' HOUR TO MINUTE");
            scope(exit) stmt.executeUpdate("RESET TIME ZONE");
            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT TIMESTAMP '2019-09-15 15:18:51.25', "
                    ~ "TIMESTAMPTZ '2019-09-15 15:18:51.25+02', DATE '2019-09-15'");
            scope(exit) rs.close();
            assertTrue(rs.next());
            // timestamp
            assertEquals(DateTime(2019, 9, 15, 15, 18, 51), rs.getDateTime(1));
            assertEquals(SysTime(DateTime(2019, 9, 15, 15, 18, 51), dur!"msecs"(250), UTC()), rs.getSysTime(1));
            assertEquals(Date(2019, 9, 15), rs.getDate(1));
            assertEquals(TimeOfDay(15, 18, 51), rs.getTime(1));
            // timestamptz: the instant, and its date and time in UTC
            assertEquals(SysTime(DateTime(2019, 9, 15, 13, 18, 51), dur!"msecs"(250), UTC()), rs.getSysTime(2));
            assertEquals(DateTime(2019, 9, 15, 13, 18, 51), rs.getDateTime(2));
            assertEquals(Date(2019, 9, 15), rs.getDate(2));
            assertEquals(TimeOfDay(13, 18, 51), rs.getTime(2));
            assertEquals(13, rs.getSysTime(2).hour); // in UTC, not at the session's +05:00
            // date: midnight
            assertEquals(DateTime(2019, 9, 15, 0, 0, 0), rs.getDateTime(3));
            assertEquals(SysTime(DateTime(2019, 9, 15, 0, 0, 0), UTC()), rs.getSysTime(3));

            // a prepared statement, microseconds, and a NULL timestamp next to a value
            PreparedStatement ps = conn.prepareStatement("SELECT CAST(NULL AS TIMESTAMP), "
                    ~ "TIMESTAMP '2019-09-15 15:18:51.123456' WHERE 1 = ?");
            scope(exit) ps.close();
            ps.setInt(1, 1);
            ddbc.core.ResultSet prs = ps.executeQuery();
            scope(exit) prs.close();
            assertTrue(prs.next());
            assertEquals(SysTime.init, prs.getSysTime(1));
            assertTrue(prs.wasNull());
            assertEquals(SysTime(DateTime(2019, 9, 15, 15, 18, 51), dur!"usecs"(123_456), UTC()), prs.getSysTime(2));

            version (USE_PGSQL) {
                // a value the libpq driver doesn't parse is kept as text: the rest of the row reads
                ddbc.core.ResultSet odd = stmt.executeQuery("SELECT TIMESTAMP 'infinity', 7");
                scope(exit) odd.close();
                assertTrue(odd.next());
                assertThrown!SQLException(odd.getSysTime(1));
                assertEquals("infinity", odd.getString(1));
                assertEquals(7, odd.getInt(2));
            }
        }

        @Test // https://github.com/buggins/ddbc/issues/239
        public void testBytesNullAndEmpty() {
            import ddbc.test.common : checkBytesNullAndEmpty;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            // an empty string is not NULL
            {
                ddbc.core.ResultSet rs = stmt.executeQuery("SELECT '', CAST(NULL AS TEXT)");
                scope(exit) rs.close();
                assertTrue(rs.next());
                const empty = rs.getString(1);
                assertTrue(empty !is null && empty.length == 0); // not a null string, which setString binds as NULL
                assertFalse(rs.wasNull());
                assertFalse(rs.isNull(1));
                assertTrue(rs.isNull(2));
                rs.getString(2);
                assertTrue(rs.wasNull());
            }
            stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_bytes");
            stmt.executeUpdate("CREATE TABLE ddbc_bytes (id INT PRIMARY KEY, b BYTEA)");
            scope(exit) stmt.executeUpdate("DROP TABLE IF EXISTS ddbc_bytes");
            checkBytesNullAndEmpty(conn, "ddbc_bytes");
        }

        /// `??` in a prepared statement is a literal `?`, for the JSONB operators `?`, `?|` and `?&` (#281).
        @Test // https://github.com/buggins/ddbc/issues/281
        public void testQuestionMarkEscape() {
            // ?? is a literal ? in prepared statements: the JSONB operators ?, ?| and ?&
            PreparedStatement ps = conn.prepareStatement(
                    `SELECT '{"a":1}'::jsonb ?? 'a', '{"a":1}'::jsonb ??| array[?], '{"a":1}'::jsonb ??& array['a', ?], ? || '?'`);
            scope(exit) ps.close();
            ps.setString(1, "b");
            ps.setString(2, "b");
            ps.setString(3, "x");
            ddbc.core.ResultSet rs = ps.executeQuery();
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertTrue(rs.getBoolean(1));
            assertFalse(rs.getBoolean(2));
            assertFalse(rs.getBoolean(3));
            assertEquals("x?", rs.getString(4));
            // also without parameters
            PreparedStatement none = conn.prepareStatement(`SELECT '{"a":1}'::jsonb ?? 'a'`);
            scope(exit) none.close();
            ddbc.core.ResultSet rs2 = none.executeQuery();
            scope(exit) rs2.close();
            assertTrue(rs2.next());
            assertTrue(rs2.getBoolean(1));
        }

        /// A `?` after a literal that ends in a backslash is a parameter: in a standard literal a backslash is an
        /// ordinary character, in an escape string `E'...'` it escapes the next one (#234).
        @Test
        public void testPlaceholdersAfterBackslashLiterals() {
            PreparedStatement ps = conn.prepareStatement(`SELECT 'C:\' || ?, E'C:\\' || ?, 'it''s ?' || ?`);
            scope(exit) ps.close();
            ps.setString(1, "a");
            ps.setString(2, "b");
            ps.setString(3, "c");
            ddbc.core.ResultSet rs = ps.executeQuery();
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertEquals(`C:\a`, rs.getString(1));
            assertEquals(`C:\b`, rs.getString(2));
            assertEquals("it's ?c", rs.getString(3));
            version (USE_PGSQL) {
                // standard_conforming_strings off: a backslash escapes in every literal (libpq driver only)
                Statement stmt = conn.createStatement();
                scope(exit) stmt.close();
                if (auto e = collectException!SQLException(stmt.executeUpdate("SET standard_conforming_strings = off"))) {
                    // PostgreSQL 19 refuses the setting: 0A000 "non-standard string literals are not supported"
                    if (e.getSQLState() != "0A000")
                        throw e;
                    writeln("  (standard_conforming_strings = off not tested: the server refuses it)");
                    return;
                }
                scope(exit) stmt.executeUpdate("SET standard_conforming_strings = on");
                PreparedStatement off = conn.prepareStatement(`SELECT 'it\'s ?' || ?`);
                scope(exit) off.close();
                off.setString(1, "d");
                ddbc.core.ResultSet rs2 = off.executeQuery();
                scope(exit) rs2.close();
                assertTrue(rs2.next());
                assertEquals("it's ?d", rs2.getString(1));
            }
        }

        @Test // https://github.com/buggins/ddbc/issues/226
        public void testNullTimestamp() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT CAST(NULL AS TIMESTAMP), CAST(NULL AS DATE), CAST(NULL AS TIME)");
            scope(exit) rs.close();
            assertTrue(rs.next());
            assertEquals(SysTime.init, rs.getSysTime(1)); // not the current time
            assertTrue(rs.wasNull());
            assertEquals(DateTime.init, rs.getDateTime(1));
            assertTrue(rs.wasNull());
            assertEquals(Date.init, rs.getDate(2));
            assertTrue(rs.wasNull());
            assertEquals(TimeOfDay.init, rs.getTime(3));
            assertTrue(rs.wasNull());
        }

        @Test
        public void testVerifyTableExists() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            ddbc.core.ResultSet resultSet = stmt.executeQuery(`SELECT * FROM pg_catalog.pg_tables WHERE tablename = 'my_first_test'`);

            assertEquals(1, resultSet.getFetchSize()); // Postgres can support getFetchSize()
            assertTrue(resultSet.next());
        }

        @Test
        public void testExecutingRawSqlInsertStatements() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            int result1 = stmt.executeUpdate(`INSERT INTO my_first_test (name) VALUES ('MY TEST')`);
            assertEquals(1, result1);

            Variant id;
            int result2 = stmt.executeUpdate(`INSERT INTO my_first_test (name) VALUES ('MY TEST')`, id);
            assertEquals(1, result2);
            //assertEquals("long", to!string(id.type));
            //assertEquals(2L, id.get!(long));
        }
    }

    // Types the driver used to reject with "Unsupported column type": https://github.com/buggins/ddbc/issues/149
    class PostgresTypesTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                "ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")),
                "CREATE TYPE ddbc_mood AS ENUM ('sad', 'happy')",
                "DROP TYPE IF EXISTS ddbc_mood"
            );
        }

        @Test
        public void testNumericArraysAndOtherTypes() {
            import ddbc.core : ResultSetMetaData, SqlType;

            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();
            auto rs = stmt.executeQuery(`SELECT 1.25::numeric(10,2) AS n, 12.00::numeric AS whole, ARRAY[1,2,3] AS a,
                ARRAY['x','y z'] AS t, '192.168.0.1'::inet AS ip, interval '1 day' AS i, ROW(1, 'a') AS r,
                '12:00+02'::timetz AS tz, B'101'::bit(3) AS b, 'v'::varchar(20) AS v, 'happy'::ddbc_mood AS mood`);
            scope(exit) rs.close();

            ResultSetMetaData meta = rs.getMetaData();
            assertEquals("numeric", meta.getColumnTypeName(1));
            assertEquals(cast(int) SqlType.NUMERIC, meta.getColumnType(1));
            assertEquals(10, meta.getPrecision(1));
            assertEquals(2, meta.getScale(1));
            assertEquals("_int4", meta.getColumnTypeName(3));
            assertEquals(cast(int) SqlType.OTHER, meta.getColumnType(3));
            assertEquals("varchar", meta.getColumnTypeName(10));
            assertEquals(20, meta.getPrecision(10));

            assertTrue(rs.next());
            assertEquals("1.25", rs.getString(1));
            assertEquals(1.25, rs.getDouble(1));
            assertEquals(12L, rs.getLong(2));
            assertThrown!SQLException(rs.getLong(1)); // not a whole number
            assertEquals("{1,2,3}", rs.getString(3));
            assertEquals(`{x,"y z"}`, rs.getString(4));
            assertEquals("192.168.0.1", rs.getString(5));
            assertEquals("1 day", rs.getString(6));
            assertEquals("(1,a)", rs.getString(7));
            assertEquals("12:00:00+02", rs.getString(8));
            assertEquals("101", rs.getString(9));
            assertEquals("happy", rs.getString(11)); // user-defined enum: https://github.com/buggins/ddbc/issues/61
        }
    }

    // Exact decimals: https://github.com/buggins/ddbc/issues/158
    class PostgresDecimalTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                "ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")),
                "CREATE TABLE ddbc_decimal (id INTEGER PRIMARY KEY, amount NUMERIC(30,4), missing NUMERIC(30,4))",
                "DROP TABLE IF EXISTS ddbc_decimal"
            );
        }

        @Test
        public void testDecimalRoundTrip() {
            checkDecimalRoundTrip(conn, "ddbc_decimal", true, ["12.3400", "-0.0005", "123456789012345678901234.5678", "0.0000"]);
        }
    }

    // POD insert and update with values that need quoting: https://github.com/buggins/ddbc/issues/88
    class PostgresPodTest : DdbcTestFixture {
        mixin UnitTest;

        private struct PodNote {
            long id;
            string name;
            Nullable!int score;
        }

        this() {
            super(
                "ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")),
                "CREATE TABLE pod_note (id SERIAL PRIMARY KEY, name VARCHAR(255) NOT NULL, score INTEGER NULL)",
                "DROP TABLE IF EXISTS pod_note"
            );
        }

        @Test
        public void testInsertAndUpdatePodWithQuotesInValues() {
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            PodNote n;
            n.name = "O'Brien";
            n.score = 5;
            assertTrue(stmt.insert!PodNote(n));
            n.name = `It's "quoted" \ text`;
            n.score.nullify();
            assertTrue(stmt.insert!PodNote(n));

            ddbc.core.ResultSet rs = stmt.executeQuery("SELECT name, score FROM pod_note ORDER BY id");
            assertTrue(rs.next());
            assertEquals("O'Brien", rs.getString(1));
            assertEquals(5, rs.getInt(2));
            assertTrue(rs.next());
            assertEquals(`It's "quoted" \ text`, rs.getString(1));
            rs.getInt(2);
            assertTrue(rs.wasNull());
            rs.close();

            stmt.executeUpdate("INSERT INTO pod_note (id, name, score) VALUES (100, 'Walter', 1)");
            PodNote w = stmt.get!PodNote(100L);
            assertEquals("Walter", w.name);
            // a double-quoted value that matches a column name used to be read as that column
            w.name = "name";
            w.score.nullify();
            assertTrue(stmt.update(w));
            w = stmt.get!PodNote(100L);
            assertEquals("name", w.name);
            assertTrue(w.score.isNull);

            w.name = `D'Artagnan \ "the" musketeer`;
            w.score = 42;
            assertTrue(stmt.update(w));
            w = stmt.get!PodNote(100L);
            assertEquals(`D'Artagnan \ "the" musketeer`, w.name);
            assertEquals(42, w.score.get);
        }
    }

    // Test parts of the interfaces related to transactions.
    class PostgresTransactionTest : DdbcTestFixture {
        mixin UnitTest;

        this() {
            super(
                "ddbc:postgresql://localhost:%s/testdb?user=testuser,password=passw0rd,ssl=false".format(environment.get("POSTGRES_PORT", "5432")),
                "CREATE TABLE records (id SERIAL PRIMARY KEY, name VARCHAR(255) NOT NULL)",
                "DROP TABLE IF EXISTS records"
                );
        }

        @Test
        public void testAutocommitOn() {
            // This is the default state, it is merely made explicit here.
            conn.setAutoCommit(true);
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Bob')`);
            conn.rollback();
            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Jim')`);
            conn.commit();

            ddbc.core.ResultSet resultSet;
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Bob'`);
            assert(resultSet.next());
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Jim'`);
            assert(resultSet.next());
        }

        @Test
        public void testAutocommitOff() {
            // With autocommit set to false, transactions must be explicitly committed.
            conn.setAutoCommit(false);
            conn.setAutoCommit(false);  // Duplicate calls should not cause errors.
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Greg')`);
            conn.rollback();
            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Tom')`);
            conn.commit();

            ddbc.core.ResultSet resultSet;
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Greg'`);
            assert(!resultSet.next());
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Tom'`);
            assert(resultSet.next());
        }

        @Test
        public void testAutocommitOffOn() {
            // A test with a user changing autocommit in between statements.
            conn.setAutoCommit(false);
            Statement stmt = conn.createStatement();
            scope(exit) stmt.close();

            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Abe')`);
            conn.setAutoCommit(true);
            stmt.executeUpdate(`INSERT INTO records (name) VALUES ('Bart')`);

            ddbc.core.ResultSet resultSet;
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Abe'`);
            assert(resultSet.next());
            resultSet = stmt.executeQuery(`SELECT * FROM records WHERE name = 'Bart'`);
            assert(resultSet.next());
        }

        @Test
        public void testTransactionIsolation() {
            // Setting isolation level is only effective in transactions.
            conn.setAutoCommit(false);
            // In PostgreSQL, READ_COMMITTED is the default.
            assert(conn.getTransactionIsolation() == TransactionIsolation.READ_COMMITTED);
            conn.setTransactionIsolation(TransactionIsolation.REPEATABLE_READ);
            assert(conn.getTransactionIsolation() == TransactionIsolation.REPEATABLE_READ);
            conn.setTransactionIsolation(TransactionIsolation.SERIALIZABLE);
            assert(conn.getTransactionIsolation() == TransactionIsolation.SERIALIZABLE);
        }
    }
}
