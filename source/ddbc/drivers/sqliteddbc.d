/**
 * DDBC - D DataBase Connector - abstraction layer for RDBMS access, with interface similar to JDBC.
 *
 * Source file ddbc/drivers/pgsqlddbc.d.
 *
 * DDBC library attempts to provide implementation independent interface to different databases.
 *
 * Set of supported RDBMSs can be extended by writing Drivers for particular DBs.
 *
 * JDBC documentation can be found here:
 * $(LINK http://docs.oracle.com/javase/1.5.0/docs/api/java/sql/package-summary.html)$(BR)
 *
 * This module contains implementation of SQLite Driver
 *
 * You can find usage examples in unittest{} sections.
 *
 * Copyright: Copyright 2013
 * License:   $(LINK www.boost.org/LICENSE_1_0.txt, Boost License 1.0).
 * Author:   Vadim Lopatin
 */
module ddbc.drivers.sqliteddbc;


version(USE_SQLITE) {
    pragma(msg, "DDBC will use SQLite driver");

    import std.algorithm;
    import std.conv;
    import std.datetime : Date, DateTime, TimeOfDay;
    import core.time : dur, Duration;
    import std.datetime.date;
    import std.datetime.systime : SysTime;
    import std.datetime.timezone : UTC;
    import std.exception : collectException, enforce;
    static if (__traits(compiles, (){ import std.logger; } )) {
        import std.logger;
    } else {
        import std.experimental.logger;
    }

    import std.stdio;
    import std.string;
    import std.variant;
    import core.sync.mutex;
    import core.time : MonoTime;
    import ddbc.common;
    import ddbc.core;
    //import ddbc.drivers.sqlite;
    import ddbc.drivers.utils;
    import etc.c.sqlite3;

    /**
     * The `SQLException` for an SQLite error, from its extended result code (`sqlite3_extended_errcode`), classified
     * (#246; SQLite has no SQLSTATE): SQLITE_BUSY_SNAPSHOT (a WAL snapshot went stale: retry the transaction) →
     * 40001; SQLITE_BUSY (still locked by another connection after `busy_timeout`) → HYT00, but 40001 with
     * `inTransaction` (except for COMMIT, which can be retried): SQLite returns it at once, skipping the busy handler,
     * when waiting could deadlock, and only a rollback frees the locks the transaction holds; SQLITE_INTERRUPT → 57014.
     * SQLITE_LOCKED is a conflict within the connection (e.g. DROP TABLE while a result set on it is open): retrying
     * doesn't help, so it isn't a timeout.
     */
    private SQLException sqliteError(int extendedCode, string msg, bool inTransaction = false) {
        enum busySnapshot = 517; // SQLITE_BUSY | (2 << 8)
        if (extendedCode == busySnapshot)
            return makeSQLException(msg, "40001", extendedCode, SQLErrorKind.transactionRollback);
        switch (extendedCode & 0xFF) {
        case SQLITE_BUSY:
            if (inTransaction)
                return makeSQLException(msg, "40001", extendedCode, SQLErrorKind.transactionRollback);
            return makeSQLException(msg, "HYT00", extendedCode, SQLErrorKind.timeout);
        case SQLITE_INTERRUPT:
            return makeSQLException(msg, "57014", extendedCode, SQLErrorKind.other);
        default:
            return makeSQLException(msg, null, extendedCode, SQLErrorKind.other);
        }
    }

    unittest {
        auto e = sqliteError(517, "database is locked");
        assert(cast(SQLTransactionRollbackException) e && e.getSQLState() == "40001" && e.getErrorCode() == 517);
        assert(cast(SQLTimeoutException) sqliteError(SQLITE_BUSY, "database is locked"));
        e = sqliteError(SQLITE_BUSY, "database is locked", true);
        assert(cast(SQLTransactionRollbackException) e && e.getSQLState() == "40001" && e.getErrorCode() == 5);
        e = sqliteError(SQLITE_LOCKED | (1 << 8), "table is locked"); // SQLITE_LOCKED_SHAREDCACHE
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() is null);
        e = sqliteError(SQLITE_INTERRUPT, "interrupted");
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() == "57014");
        e = sqliteError(SQLITE_CONSTRAINT | (8 << 8), "UNIQUE constraint failed"); // SQLITE_CONSTRAINT_UNIQUE
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() is null && e.getErrorCode() == 2067);
    }
    import std.traits : isSomeString;


    version (Windows) {
        // manually link in dub.json
        //pragma (lib, "sqlite3");
    } else version (linux) {
        pragma (lib, "sqlite3");
    } else version (OSX) {
        pragma (lib, "sqlite3");
    } else version (Posix) {
        pragma (lib, "libsqlite3");
    } else {
        pragma (msg, "You will need to manually link in the SQLite library.");
    }

    // version(unittest) {
    //     /*
    //         To allow unit tests using PostgreSQL server,
    //      */
    //     /// change to false to disable tests on real PostgreSQL server
    //     immutable bool SQLITE_TESTS_ENABLED = true;
    //     /// change parameters if necessary
    //     const string SQLITE_UNITTEST_URL = "sqlite::memory:"; // "sqlite:ddbctest.sqlite";

    //     static if (SQLITE_TESTS_ENABLED) {
    //         /// use this data source for tests
    //         DataSource createUnitTestSQLITEDataSource() {
    //             return createConnectionPool(SQLITE_UNITTEST_URL);
    //         }
    //     }
    // }

    /// SQLite date and time text, parsed by its structure (#225): an optional date, an optional time of day
    /// with any number of fraction digits, an optional `Z` or `±HH:MM` offset (a space before it allowed).
    private struct SqliteTimestamp {
        bool hasDate, hasTime, hasOffset;
        bool simpleDate; // YYYY-MMM-DD: Phobos' simple form, local time without an offset
        bool basicDate; // YYYYMMDD
        Date date;
        TimeOfDay time;
        Duration fraction;
        Duration offset;

        /// The point in time. Text without an offset is UTC (as ddbc writes it), except Phobos' simple form,
        /// which `setVariant` wrote for a local `SysTime` before ddbc 0.17: local time, as it always read.
        SysTime toSysTime() const @safe {
            import std.datetime.timezone : LocalTime, SimpleTimeZone;

            const dt = DateTime(hasDate ? date : Date(), hasTime ? time : TimeOfDay());
            if (!hasOffset && simpleDate)
                return SysTime(dt, fraction, LocalTime());
            if (!hasOffset || offset == Duration.zero)
                return SysTime(dt, fraction, UTC());
            return SysTime(dt, fraction, new immutable SimpleTimeZone(offset));
        }

        /// The date and time as written, whatever the offset (#201); the fraction is dropped.
        DateTime written() const @safe pure nothrow {
            return DateTime(hasDate ? date : Date(), hasTime ? time : TimeOfDay());
        }
    }

    /// Parses `text` as `[date][( |T)time][fraction][ ][Z|±HH:MM]`. Dates: `YYYY-MM-DD` (with a sign or more
    /// year digits, as `toISOExtString` writes years outside 0000-9999), `YYYY-MMM-DD` (Phobos' simple form),
    /// `YYYYMMDD` (how ddbc wrote dates before 0.15; with a sign and more year digits as `toISOString` writes
    /// them); times: `HH:MM[:SS]`, `HHMMSS` (before 0.14.2, alone or
    /// after `YYYYMMDDT`). Surrounding whitespace is allowed.
    ///
    /// `basicTime`: whether `HHMMSS` alone is a time of day (only `getTime` reads that form; to the other
    /// getters six digits are no date).
    ///
    /// Throws: `DateTimeException` for anything else.
    private SqliteTimestamp parseSqliteTimestamp(S)(in S input, bool basicTime = false) @safe
        if (isSomeString!S) {
        import std.ascii : isAlpha, isDigit;
        import std.string : strip;

        const s = to!string(input).strip;
        SqliteTimestamp r;
        size_t i;
        bool digitsAt(size_t from, size_t count) {
            if (from + count > s.length)
                return false;
            foreach (c; s[from .. from + count])
                if (!isDigit(c))
                    return false;
            return true;
        }
        void fail() {
            throw new DateTimeException("Unknown SQLite date/time text: " ~ s);
        }

        // the date
        size_t yearEnd = (s.length && (s[0] == '+' || s[0] == '-')) ? 1 : 0;
        const yearStart = yearEnd;
        while (yearEnd < s.length && isDigit(s[yearEnd]))
            yearEnd++;
        const yearDigits = yearEnd - yearStart;
        if (yearDigits >= 4 && yearEnd + 6 <= s.length && s[yearEnd] == '-' && digitsAt(yearEnd + 1, 2)
                && s[yearEnd + 3] == '-' && digitsAt(yearEnd + 4, 2)) {
            r.date = Date.fromISOExtString(s[0 .. yearEnd + 6]); // [±]YYYY-MM-DD
            r.hasDate = true;
            i = yearEnd + 6;
        } else if (yearStart == 0 && yearDigits == 4 && s.length >= 11 && s[4] == '-' && isAlpha(s[5])
                && isAlpha(s[6]) && isAlpha(s[7]) && s[8] == '-' && digitsAt(9, 2)) {
            r.date = Date.fromSimpleString(s[0 .. 11]); // YYYY-MMM-DD
            r.hasDate = r.simpleDate = true;
            i = 11;
        } else if ((yearDigits == 8 || (yearStart == 1 && yearDigits > 8))
                && (yearEnd == s.length || s[yearEnd] == 'T')) {
            r.date = Date.fromISOString(s[0 .. yearEnd]); // YYYYMMDD, or with a sign and more year digits
            r.hasDate = r.basicDate = true;
            i = yearEnd;
        }
        bool timeFollows = i == 0; // a time of day alone, or after a date and its separator
        if (r.hasDate && i < s.length && (s[i] == ' ' || s[i] == 'T') && i + 1 < s.length && isDigit(s[i + 1])) {
            i++; // the separator before the time
            timeFollows = true;
        }
        // the time of day
        if (i < s.length && isDigit(s[i]) && timeFollows) {
            bool seconds = true;
            if (digitsAt(i, 2) && i + 5 <= s.length && s[i + 2] == ':' && digitsAt(i + 3, 2)) {
                int second;
                const hour = to!int(s[i .. i + 2]), minute = to!int(s[i + 3 .. i + 5]);
                i += 5;
                seconds = i + 3 <= s.length && s[i] == ':' && digitsAt(i + 1, 2);
                if (seconds) {
                    second = to!int(s[i + 1 .. i + 3]);
                    i += 3;
                }
                r.time = TimeOfDay(hour, minute, second);
            } else if (digitsAt(i, 6) && (i + 6 == s.length || !isDigit(s[i + 6]))
                    && (r.basicDate || (!r.hasDate && basicTime))) {
                r.time = TimeOfDay.fromISOString(s[i .. i + 6]); // HHMMSS
                i += 6;
            } else
                fail();
            r.hasTime = true;
            if (seconds && i + 1 < s.length && s[i] == '.' && isDigit(s[i + 1])) {
                i++;
                long hnsecs;
                int digits;
                for (; i < s.length && isDigit(s[i]); i++) {
                    if (digits < 7) { // SysTime's resolution: 100 ns
                        hnsecs = hnsecs * 10 + (s[i] - '0');
                        digits++;
                    }
                }
                for (; digits < 7; digits++)
                    hnsecs *= 10;
                r.fraction = dur!"hnsecs"(hnsecs);
            }
        }
        // the offset
        if (r.hasDate || r.hasTime) {
            size_t j = i;
            if (j < s.length && s[j] == ' ')
                j++;
            if (j + 1 == s.length && s[j] == 'Z') {
                r.hasOffset = true;
                i = j + 1;
            } else if (j < s.length && (s[j] == '+' || s[j] == '-') && digitsAt(j + 1, 2)) {
                const sign = s[j] == '-' ? -1 : 1;
                const hours = to!int(s[j + 1 .. j + 3]);
                int minutes;
                size_t k = j + 3;
                if (k + 3 <= s.length && s[k] == ':' && digitsAt(k + 1, 2)) {
                    minutes = to!int(s[k + 1 .. k + 3]);
                    k += 3;
                } else if (digitsAt(k, 2)) {
                    minutes = to!int(s[k .. k + 2]);
                    k += 2;
                }
                if (hours > 23 || minutes > 59)
                    fail();
                r.offset = sign * (dur!"hours"(hours) + dur!"minutes"(minutes));
                r.hasOffset = true;
                i = k;
            }
        }
        if (i != s.length || !(r.hasDate || r.hasTime))
            fail();
        return r;
    }

    private static unittest {
        // the issue's forms (#225): a fraction of any length without a zone, a space before the offset, years
        // outside 0000-9999
        auto t = parseSqliteTimestamp("2019-09-15T15:18:51.25");
        assert(t.toSysTime() == SysTime(DateTime(2019, 9, 15, 15, 18, 51), dur!"msecs"(250), UTC()));
        t = parseSqliteTimestamp("2019-09-15 15:18:51.123456");
        assert(t.toSysTime().fracSecs == dur!"usecs"(123_456));
        assert(parseSqliteTimestamp("2019-09-15 15:18:51.5").written == DateTime(2019, 9, 15, 15, 18, 51));
        t = parseSqliteTimestamp("2019-09-15 01:30:00 -05:00");
        assert(t.toSysTime() == SysTime(DateTime(2019, 9, 15, 6, 30, 0), UTC()));
        assert(t.written == DateTime(2019, 9, 15, 1, 30, 0));
        assert(parseSqliteTimestamp("+10000-01-01").date == Date(10000, 1, 1));
        assert(parseSqliteTimestamp("-0001-01-01 00:00:00").date == Date(-1, 1, 1));
        assert(parseSqliteTimestamp("+10000-01-01 12:00:00.5Z").toSysTime()
                == SysTime(DateTime(10000, 1, 1, 12, 0, 0), dur!"msecs"(500), UTC()));
        // what older ddbc versions wrote
        assert(parseSqliteTimestamp("20190915").date == Date(2019, 9, 15));
        assert(parseSqliteTimestamp("20190915T151851").written == DateTime(2019, 9, 15, 15, 18, 51));
        assert(parseSqliteTimestamp("151851", true).time == TimeOfDay(15, 18, 51));
        // Phobos' simple form, offsets without a colon, a time of day alone
        assert(parseSqliteTimestamp("2019-Sep-15 15:18:51.5Z").toSysTime().fracSecs == dur!"msecs"(500));
        assert(parseSqliteTimestamp("2019-09-15T15:18:51+0130").offset == dur!"minutes"(90));
        t = parseSqliteTimestamp("15:18");
        assert(!t.hasDate && t.time == TimeOfDay(15, 18, 0));
        // Phobos' simple form without an offset is local time, as it always read; the ISO forms are UTC
        import std.datetime.timezone : LocalTime;
        assert(parseSqliteTimestamp("2019-Sep-15 15:18:51").toSysTime()
                == SysTime(DateTime(2019, 9, 15, 15, 18, 51), LocalTime()));
        assert(parseSqliteTimestamp("2019-09-15 15:18:51").toSysTime()
                == SysTime(DateTime(2019, 9, 15, 15, 18, 51), UTC()));
        // anything else: no separator after the date, out-of-range offsets, HHMMSS after an extended date,
        // a fraction without seconds
        import std.exception : assertThrown;
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-15 15:18:51 junk"));
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-1515:18"));
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-15 10:00:00+99:99"));
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-15 10:00:00+02:75"));
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-15T151851"));
        assertThrown!DateTimeException(parseSqliteTimestamp("2019-09-15 15:18.5"));
        assertThrown!DateTimeException(parseSqliteTimestamp("151851")); // HHMMSS alone: getTime only
    }


    /// `YYYYMMDD`: how `setDate` wrote dates before ddbc 0.15 (#201). Only the date and timestamp getters read it,
    /// so `getTime` doesn't take such a date for midnight.
    private bool isLegacyDate(S)(in S s) @safe pure nothrow @nogc
        if (isSomeString!S) {
        return s.length == 8 && s.representation.all!(c => c >= '0' && c <= '9');
    }


    private static unittest {
        assert(isLegacyDate("20190915"));
        assert(!isLegacyDate("15:18:51"));

        assert(parseSqliteTimestamp("2019-09-15T23:30:00+02:00").written == DateTime(2019, 9, 15, 23, 30, 0));
        assert(parseSqliteTimestamp("2019-09-15 15:18:51").written == DateTime(2019, 9, 15, 15, 18, 51));
        assert(parseSqliteTimestamp("2019-09-15 15:18:51.12Z").written == DateTime(2019, 9, 15, 15, 18, 51));
        assert(parseSqliteTimestamp("2019-09-15 23:30:00+02:00").written == DateTime(2019, 9, 15, 23, 30, 0));
        assert(parseSqliteTimestamp("20190915T151851-05:00").written == DateTime(2019, 9, 15, 15, 18, 51));
        assert(parseSqliteTimestamp("2019-09-15 23:30:00+02:00").toSysTime() == SysTime(DateTime(2019, 9, 15, 21, 30, 0), UTC()));
        // years beyond 9999 and before 1, as setSysTime writes them
        assert(parseSqliteTimestamp("+10000-01-01T00:00:00Z").toSysTime() == SysTime(DateTime(10000, 1, 1), UTC()));
        assert(parseSqliteTimestamp("-0001-01-01T00:00:00Z").toSysTime() == SysTime(DateTime(-1, 1, 1), UTC()));
        // the basic form with a signed year (SysTime.toISOString; setSysTime doesn't write it)
        assert(parseSqliteTimestamp("+100000101T000000Z").toSysTime() == SysTime(DateTime(10000, 1, 1), UTC()));
        // surrounding whitespace, which the Phobos parsers allow
        assert(parseSqliteTimestamp(" 2019-09-15T15:18:51Z").toSysTime() == SysTime(DateTime(2019, 9, 15, 15, 18, 51), UTC()));
        assert(parseSqliteTimestamp(" 2019-09-15 15:18:51Z ").toSysTime() == SysTime(DateTime(2019, 9, 15, 15, 18, 51), UTC()));

        import std.exception : assertThrown;
    }


    private static unittest {
        DateTime hm = parseSqliteTimestamp("15:18").written; // HH:MM
        DateTime hms = parseSqliteTimestamp("15:18:51").written; // HH:MM:SS

        DateTime hmss = parseSqliteTimestamp("15:18:51.500").written; // HH:MM:SS.SSS
        assert(hmss.toISOExtString() == "0001-01-01T15:18:51"); // it'll lose the precision and default to 0001-01-01


        DateTime ymd = parseSqliteTimestamp("2019-09-15").written; // YYYY-MM-DD
        parseSqliteTimestamp("2019-Sep-15").written;
        DateTime ymdhm = parseSqliteTimestamp("2019-09-15 15:18").written; // YYYY-MM-DD HH:MM
        DateTime ymdthm = parseSqliteTimestamp("2019-09-15T15:18").written; // YYYY-MM-DDTHH:MM

        DateTime nonstandard = parseSqliteTimestamp("20190915T151851").written; // YYYYMMDDTHHMMSS

        DateTime ymdhms = parseSqliteTimestamp("2019-09-15 15:18:51").written; // YYYY-MM-DD HH:MM:SS

        DateTime ymdhmss = parseSqliteTimestamp("2019-09-15 15:18:51.500").written; // YYYY-MM-DD HH:MM:SS.SSS
        assert(ymdhmss.toISOExtString() == "2019-09-15T15:18:51"); // it'll lose the precision

        DateTime ymdthms = parseSqliteTimestamp("2019-09-15T15:18:51").written; // YYYY-MM-DDTHH:MM:SS
        parseSqliteTimestamp("2019-Sep-15T15:18:51").written; // YYYY-MMM-DDTHH:MM:SS

        DateTime ymdthmss = parseSqliteTimestamp("2019-09-15T15:18:51.500").written; // YYYY-MM-DDTHH:MM:SS.SSS
        assert(ymdthmss.toISOExtString() == "2019-09-15T15:18:51"); // it'll lose the precision

        // todo. SQLite DATETIME values can also have timezone : [+-]HH:MM or Z (for UTC)
        // as well as greater preciion than a std.datetime.date : DateTime can handle.
        // we need to add support for std.datetime.systime : SysTime so that we can do:
        //      SysTime.fromISOExtString("2018-01-01T10:30:00Z");
        // see: https://github.com/buggins/ddbc/issues/62

        SysTime nonstandardUtc = parseSqliteTimestamp("20190915T151851Z").toSysTime(); // YYYYMMDDTHHMMSSZ

        parseSqliteTimestamp("2018-01-01T10:30:00Z").toSysTime();
        parseSqliteTimestamp("2010-Dec-30 00:00:00Z").toSysTime(); // values may come back from db in this format

        // values may come back from db without tz
        parseSqliteTimestamp("2019-09-22 20:54:57").toSysTime();
        //parseSqliteTimestamp("2019-09-22T20:54").toSysTime();

        SysTime ymdthmssUtc = parseSqliteTimestamp("2019-09-15T15:18:51.500Z").toSysTime(); // YYYY-MM-DDTHH:MM:SS.SSSZ
        assert(ymdthmssUtc.toISOExtString() == "2019-09-15T15:18:51.5Z", ymdthmssUtc.toISOExtString());

        SysTime ymdthmssUtcPlus2 = parseSqliteTimestamp("2019-09-15T15:18:51.500+02:00").toSysTime(); // YYYY-MM-DDTHH:MM:SS.SSS+HH:MM
        assert(ymdthmssUtcPlus2.toISOExtString() == "2019-09-15T15:18:51.5+02:00", ymdthmssUtcPlus2.toISOExtString());
    }

    // SQLite's progress handler under a query timeout: interrupts the running statement at the deadline (#247).
    private extern (C) int interruptAtDeadline(void* connection) nothrow {
        auto c = cast(SQLITEConnection) connection;
        if (MonoTime.currTime < c.deadline)
            return 0;
        c.timedOut = true;
        return 1; // SQLITE_INTERRUPT
    }

    class SQLITEConnection : ddbc.core.Connection, ConnectionResetter {
    private:
        string filename;
        sqlite3 * conn;
        bool closed;
        CurrentStatement current; // the statement whose step runs, for Statement.cancel() (#247)
        Mutex cancelLock; // Statement.cancel() doesn't take the connection's lock: this keeps close() from freeing
                          // the handle while it's interrupted
        MonoTime deadline; // the query timeout's, while `underTimeout` runs
        bool timedOut; // the query timeout interrupted the last statement

        /// Runs `action` (steps of statements) under a query timeout of `seconds` (none if 0): SQLite's progress
        /// handler interrupts it at the deadline, and `failure` reports SQLITE_INTERRUPT as a timeout (#247). Call
        /// with the lock held.
        T underTimeout(T)(int seconds, lazy T action) {
            import core.time : dur;

            timedOut = false;
            if (seconds <= 0)
                return action();
            deadline = MonoTime.currTime + dur!"seconds"(seconds);
            sqlite3_progress_handler(conn, 1000, &interruptAtDeadline, cast(void*) this);
            scope (exit)
                sqlite3_progress_handler(conn, 0, null, null);
            return action();
        }
        bool autocommit = true;
        Mutex mutex;


        SQLITEStatement [] activeStatements;

        void closeUnclosedStatements() {
            SQLITEStatement [] list = activeStatements.dup;
            foreach(stmt; list) {
                stmt.close();
            }
        }

        void checkClosed() {
            if (closed)
                throw makeSQLException("Connection is already closed", "08003", 0, SQLErrorKind.connection);
        }

        bool beginFailed; // the driver's BEGIN after a COMMIT or ROLLBACK failed: no transaction, nothing lost

        /// Why there is no transaction, for the errors that refuse statements.
        string transactionLostMessage() {
            return beginFailed ? "the driver couldn't start the next transaction; call rollback() to continue"
                : transactionLostText;
        }

        enum transactionLostText = "SQLite rolled back the transaction after an error (or a COMMIT or ROLLBACK "
            ~ "statement ended it); call rollback() to continue";

        /// With auto-commit off the driver keeps a transaction open; true when SQLite has none (#243): it rolls back
        /// by itself after some errors (SQLITE_FULL, SQLITE_IOERR, SQLITE_NOMEM, SQLITE_INTERRUPT, ...), and a
        /// statement would then run in auto-commit mode.
        bool transactionLost() {
            return !autocommit && sqlite3_get_autocommit(conn) != 0;
        }

        /// Called with the lock held before a statement runs.
        void checkTransaction() {
            if (transactionLost())
                throw makeSQLException("Can't run statements: " ~ transactionLostMessage, "25000", 0,
                    SQLErrorKind.other);
        }

        /// The exception for a failed statement, from the connection's last error, saying so when SQLite rolled the
        /// transaction back. `commit`: the statement was COMMIT, which can be retried after SQLITE_BUSY.
        SQLException failure(string msg, bool commit = false) {
            const code = sqlite3_extended_errcode(conn);
            if (transactionLost())
                msg ~= " - " ~ transactionLostMessage;
            if ((code & 0xFF) == SQLITE_INTERRUPT && timedOut) // the query timeout's interrupt (#247)
                return makeSQLException(msg, "HYT00", code, SQLErrorKind.timeout);
            return sqliteError(code, msg, !commit && sqlite3_get_autocommit(conn) == 0);
        }

        /// Runs the driver's own transaction statements (BEGIN, COMMIT, ROLLBACK), bypassing checkTransaction.
        /// `after` names a statement that already succeeded (e.g. "COMMIT" before a BEGIN): an error then says so,
        /// instead of reporting a lost transaction.
        void execInternal(string sql, string after = null) {
            char* errmsg;
            int res = sqlite3_exec(conn, toStringz(sql), null, null, &errmsg);
            if (res != SQLITE_OK) {
                string msg = "Error #" ~ to!string(res) ~ " while executing " ~ sql ~ " : "
                    ~ (errmsg is null ? getError() : copyCString(errmsg));
                sqlite3_free(errmsg);
                if (after.length) {
                    beginFailed = true;
                    throw new SQLException(after ~ " succeeded, but starting the next transaction failed: " ~ msg);
                }
                throw failure(msg, sql == "COMMIT");
            }
            if (sql == "BEGIN")
                beginFailed = false;
        }

    public:

        // db connections are DialectAware
        override DialectType getDialectType() {
            return DialectType.SQLITE;
        }

        private string getError() {
            return copyCString(sqlite3_errmsg(conn));
        }

        void lock() {
            mutex.lock();
        }

        void unlock() {
            mutex.unlock();
        }

        sqlite3 * getConnection() { return conn; }


        void onStatementClosed(SQLITEStatement stmt) {
            myRemove(activeStatements, stmt);
        }

        this(string url, string[string] params) {
            mutex = new Mutex();
            cancelLock = new Mutex();
            extractParamsFromURL(url, params);
            if (url.startsWith("sqlite:"))
                url = url[7 .. $];
            this.filename = url;
            // milliseconds to wait for another connection's lock before failing with SQLITE_BUSY (default 0)
            int busyTimeout = 0;
            if (auto timeout = "busy_timeout" in params) {
                try
                    busyTimeout = to!int(*timeout);
                catch (ConvException e)
                    throw new SQLException("Invalid busy_timeout (milliseconds): " ~ *timeout, e);
                if (busyTimeout < 0)
                    throw new SQLException("Invalid busy_timeout (milliseconds): " ~ *timeout);
            }
            //writeln("trying to connect");
            int res = sqlite3_open(toStringz(filename), &conn);
            if(res != SQLITE_OK) {
                string msg = "SQLITE Error " ~ to!string(res) ~ " while trying to open DB " ~ filename ~ " : " ~ getError();
                const code = conn is null ? res : sqlite3_extended_errcode(conn);
                sqlite3_close(conn); // SQLite allocates the handle also when opening fails
                conn = null;
                throw makeSQLException(msg, "08001", code, SQLErrorKind.connection);
            }
            assert(conn !is null);
            closed = false;
            if (busyTimeout)
                sqlite3_busy_timeout(conn, busyTimeout);
            setAutoCommit(true);
        }

        override void close() {
            checkClosed();

            lock();
            scope(exit) unlock();

            closeUnclosedStatements();
            cancelLock.lock();
            scope (exit)
                cancelLock.unlock();
            int res = sqlite3_close(conn);
            if (res != SQLITE_OK)
                throw new SQLException("SQLITE Error " ~ to!string(res) ~ " while trying to close DB " ~ filename ~ " : " ~ getError());
            closed = true;
        }

        override void commit() {
            checkClosed();
            if (autocommit)
                return;
            lock();
            scope(exit) unlock();

            if (transactionLost())
                throw makeSQLException("Can't commit: " ~ transactionLostMessage, "25000", 0, SQLErrorKind.other);
            execInternal("COMMIT"); // on SQLITE_BUSY the transaction stays open and commit() can be retried

            // Simulate autocommit being off by immediately starting a new transaction.
            execInternal("BEGIN", "COMMIT");
        }

        override Statement createStatement() {
            checkClosed();

            lock();
            scope(exit) unlock();

            SQLITEStatement stmt = new SQLITEStatement(this);
            activeStatements ~= stmt;
            return stmt;
        }

        PreparedStatement prepareStatement(string sql) {
            checkClosed();

            lock();
            scope(exit) unlock();

            SQLITEPreparedStatement stmt = new SQLITEPreparedStatement(this, sql);
            activeStatements ~= cast(SQLITEStatement)stmt;
            return stmt;
        }

        override string getCatalog() {
            return "default";
        }

        /// Sets the given catalog name in order to select a subspace of this Connection object's database in which to work.
        override void setCatalog(string catalog) {
            checkClosed();
            throw new SQLException("Not implemented");
        }

        override bool isClosed() {
            return closed;
        }

        override void rollback() {
            checkClosed();
            if (autocommit)
                return;
            lock();
            scope(exit) unlock();

            if (transactionLost()) // after SQLite's own rollback there's nothing to roll back
                execInternal("BEGIN", "SQLite's rollback");
            else {
                execInternal("ROLLBACK");
                execInternal("BEGIN", "ROLLBACK");
            }
        }
        /// Ends an open transaction, also one started in SQL (`BEGIN`) with auto-commit on: the connection pool
        /// calls it when the connection is returned (#245).
        void resetForPool() {
            checkClosed();
            if (!autocommit) {
                rollback();
                return;
            }
            lock();
            scope(exit) unlock();
            if (sqlite3_get_autocommit(conn) == 0)
                execInternal("ROLLBACK");
        }

        override bool getAutoCommit() {
            return autocommit;
        }
        override void setAutoCommit(bool autoCommit) {
            checkClosed();
            if (this.autocommit == autoCommit)
                return;
            lock();
            scope(exit) unlock();

            if (autoCommit) {
                // If switching on autocommit, commit any ongoing transaction.
                if (transactionLost())
                    throw makeSQLException("Can't commit: " ~ transactionLostMessage, "25000", 0, SQLErrorKind.other);
                execInternal("COMMIT");
            } else {
                // If switching off autocommit, start a transaction.
                execInternal("BEGIN");
            }
            this.autocommit = autoCommit;
        }

        /**
         * In Sqlite, transaction isolation levels are ALWAYS serializable.
         * See_Also: https://www.sqlite.org/isolation.html
         */
        override TransactionIsolation getTransactionIsolation() {
            return TransactionIsolation.SERIALIZABLE;
        }

        /**
         * This method has no effect, because Sqlite does not support isolation levels.
         * See_Also: https://www.sqlite.org/isolation.html
         */
        override void setTransactionIsolation(TransactionIsolation level) {
        }
    }

    class SQLITEStatement : Statement {
    private:
        SQLITEConnection conn;
        //  Command * cmd;
        //  ddbc.drivers.mysql.ResultSet rs;
        SQLITEResultSet resultSet;

        bool closed;
        ulong cancelSerial; // for cancel(): see CurrentStatement; a statement's internal prepared one takes its number
        SQLITEStatement owner; // the statement whose internal prepared statement this is: its query timeout counts

        /// Runs `action` (calls of `sqlite3_step`) as this statement: the current one for cancel(), under the query
        /// timeout (an internal prepared statement's owner's, read at each call; #247).
        T runStep(T)(lazy T action) {
            conn.current.set(cancelSerial);
            scope (exit)
                conn.current.clear(); // a late cancel() must not interrupt the connection's next statement or commit
            return conn.underTimeout(owner !is null ? owner.queryTimeoutSeconds : queryTimeoutSeconds, action);
        }

    public:
        mixin QueryTimeoutProperty;

        /// Interrupts what this statement runs (its execution, or a fetch of its result set) with
        /// `sqlite3_interrupt` (#247). SQLite interrupts every statement running on the connection then, and rolls
        /// the transaction back when the interrupted statement writes. Between two fetches nothing runs: a cancel
        /// then does nothing.
        override void cancel() {
            if (closed || !conn.current.isCurrent(cancelSerial))
                return;
            conn.cancelLock.lock();
            scope (exit)
                conn.cancelLock.unlock();
            if (!conn.closed && conn.current.isCurrent(cancelSerial))
                sqlite3_interrupt(conn.conn);
        }

        // statements are DialectAware
        override DialectType getDialectType() {
            return conn.getDialectType();
        }

        void checkClosed() {
            enforce!SQLException(!closed, "Statement is already closed");
        }

        void lock() {
            conn.lock();
        }

        void unlock() {
            conn.unlock();
        }

        this(SQLITEConnection conn) {
            this.conn = conn;
            cancelSerial = newStatementSerial();
        }

        /// The statement's internal prepared statement for `sql`, with its number and its query timeout (#247).
        private PreparedStatement prepareInternal(string sql) {
            auto ps = cast(SQLITEStatement) conn.prepareStatement(sql);
            ps.owner = this;
            ps.cancelSerial = cancelSerial;
            return cast(PreparedStatement) ps;
        }

    public:
        SQLITEConnection getConnection() {
            checkClosed();
            return conn;
        }

        private PreparedStatement _currentStatement;
        private ResultSet _currentResultSet;

        private void closePreparedStatement() {
            if (_currentResultSet !is null) {
                _currentResultSet.close();
                _currentResultSet = null;
            }
            if (_currentStatement !is null) {
                _currentStatement.close();
                _currentStatement = null;
            }
        }

        override ddbc.core.ResultSet executeQuery(string query) {
            closePreparedStatement();
            _currentStatement = prepareInternal(query);
            trace(_currentStatement);
            _currentResultSet = _currentStatement.executeQuery();
            return _currentResultSet;
        }

    //    string getError() {
    //        return copyCString(PQerrorMessage(conn.getConnection()));
    //    }

        override int executeUpdate(string query) {
            Variant dummy;
            return executeUpdate(query, dummy);
        }

        override int executeUpdate(string query, out Variant insertId) {
            closePreparedStatement();
            _currentStatement = prepareInternal(query);

            trace(_currentStatement);

            return _currentStatement.executeUpdate(insertId);
        }

        override void close() {
            checkClosed();
            lock();
            scope(exit) unlock();
            closePreparedStatement();
            closed = true;
            conn.onStatementClosed(this);
        }

        void closeResultSet() {
        }
    }

    class SQLITEPreparedStatement : SQLITEStatement, PreparedStatement {
        string query;
        int paramCount;

        sqlite3_stmt * stmt;

        bool done;
        bool preparing;

        ResultSetMetaData metadata;
        ParameterMetaData paramMetadata;
        this(SQLITEConnection conn, string query) {
            super(conn);
            this.query = query;

            int res = sqlite3_prepare_v2(
                conn.getConnection(),            /* Database handle */
                toStringz(query),       /* SQL statement, UTF-8 encoded */
                cast(int)query.length,              /* Maximum length of zSql in bytes. */
                &stmt,  /* OUT: Statement handle */
                null     /* OUT: Pointer to unused portion of zSql */
                );
            if (res != SQLITE_OK)
                throw conn.failure("Error #" ~ to!string(res) ~ " while preparing statement " ~ query ~ " : " ~ conn.getError());
            paramMetadata = createParamMetadata();
            paramCount = paramMetadata.getParameterCount();
            metadata = createMetadata();
            resetParams();
            preparing = true;
        }
        bool[] paramIsSet;
        void resetParams() {
            paramIsSet = new bool[paramCount];
        }
        // before execution of query
        private void allParamsSet() {
            for(int i = 0; i < paramCount; i++) {
                enforce!SQLException(paramIsSet[i], "Parameter " ~ to!string(i + 1) ~ " is not set");
            }
            if (preparing) {
                preparing = false;
            } else {
                closeResultSet();
                sqlite3_reset(stmt);
            }
        }
        // before setting any parameter
        private void checkIndex(int index) {
            if (index < 1 || index > paramCount)
                throw new SQLException("Parameter index " ~ to!string(index) ~ " is out of range");
            if (!preparing) {
                closeResultSet();
                sqlite3_reset(stmt);
                preparing = true;
            }
        }
        ref Variant getParam(int index) {
            throw new SQLException("Not implemented");
            //      checkIndex(index);
            //      return cmd.param(cast(ushort)(index - 1));
        }
    public:

        // prepared statements are DialectAware
        override DialectType getDialectType() {
            return conn.getDialectType();
        }

        SqlType sqliteToSqlType(int t) {
            switch(t) {
                case SQLITE_INTEGER: return SqlType.BIGINT;
                case SQLITE_FLOAT: return SqlType.DOUBLE;
                case SQLITE3_TEXT: return SqlType.VARCHAR;
                case SQLITE_BLOB: return SqlType.BLOB;
                case SQLITE_NULL: return SqlType.NULL;
                default:
                    return SqlType.BLOB;
            }
        }

        ResultSetMetaData createMetadata() {
            int fieldCount = sqlite3_column_count(stmt);
            ColumnMetadataItem[] list = new ColumnMetadataItem[fieldCount];
            for(int i = 0; i < fieldCount; i++) {
                ColumnMetadataItem item = new ColumnMetadataItem();
                item.label = copyCString(sqlite3_column_origin_name(stmt, i));
                item.name = copyCString(sqlite3_column_name(stmt, i));
                item.schemaName = copyCString(sqlite3_column_database_name(stmt, i));
                item.tableName = copyCString(sqlite3_column_table_name(stmt, i));
                item.type = sqliteToSqlType(sqlite3_column_type(stmt, i));
                list[i] = item;
            }
            return new ResultSetMetaDataImpl(list);
        }

        ParameterMetaData createParamMetadata() {
            int fieldCount = sqlite3_bind_parameter_count(stmt);
            ParameterMetaDataItem[] res = new ParameterMetaDataItem[fieldCount];
            for(int i = 0; i < fieldCount; i++) {
                ParameterMetaDataItem item = new ParameterMetaDataItem();
                item.type = SqlType.VARCHAR;
                res[i] = item;
            }
            paramCount = fieldCount;
            return new ParameterMetaDataImpl(res);
        }

        override void close() {
            if (closed)
                return;
            checkClosed();
            lock();
            scope(exit) unlock();

            closeResultSet();
            // sqlite3_finalize returns the error of the statement's last step, which was reported then. The statement
            // is freed either way: it must count as closed, or closing the connection finalizes it again (#243).
            sqlite3_finalize(stmt);
            stmt = null;
            closed = true;
            conn.onStatementClosed(this);
        }


        /// Retrieves a ResultSetMetaData object that contains information about the columns of the ResultSet object that will be returned when this PreparedStatement object is executed.
        override ResultSetMetaData getMetaData() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return metadata;
        }

        /// Retrieves the number, types and properties of this PreparedStatement object's parameters.
        override ParameterMetaData getParameterMetaData() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return paramMetadata;
        }

        override int executeUpdate(out Variant insertId) {
            //throw new SQLException("Not implemented");
            checkClosed();
            lock();
            scope(exit) unlock();
            allParamsSet();
            conn.checkTransaction();

            int rowsAffected = 0;
            int res = runStep(sqlite3_step(stmt));
            if (res == SQLITE_DONE) {
                insertId = Variant(sqlite3_last_insert_rowid(conn.getConnection()));
                rowsAffected = sqlite3_changes(conn.getConnection());
                done = true;
            } else if (res == SQLITE_ROW) {
                // row is available (e.g. INSERT ... RETURNING, which made all its changes on this first step); a
                // statement left in progress would keep its lock and block COMMIT
                sqlite3_reset(stmt); // completes it: sqlite3_changes counts completed statements only
                insertId = Variant(sqlite3_last_insert_rowid(conn.getConnection()));
                rowsAffected = sqlite3_changes(conn.getConnection());
            } else {
                string msg = "Error #" ~ to!string(res) ~ " while trying to execute prepared statement " ~ query ~ " : " ~ conn.getError();
                sqlite3_reset(stmt);
                throw conn.failure(msg);
            }
            return rowsAffected;
        }

        override int executeUpdate() {
            Variant insertId;
            return executeUpdate(insertId);
        }

        override ddbc.core.ResultSet executeQuery() {
            checkClosed();
            lock();
            scope(exit) unlock();
            allParamsSet();
            enforce!SQLException(metadata.getColumnCount() > 0, "Query doesn't return result set");
            conn.checkTransaction();
            resultSet = new SQLITEResultSet(this, stmt, getMetaData());
            return resultSet;
        }

        override void clearParameters() {
            throw new SQLException("Not implemented");
            //      checkClosed();
            //      lock();
            //      scope(exit) unlock();
            //      for (int i = 1; i <= paramCount; i++)
            //          setNull(i);
        }

        override void setFloat(int parameterIndex, float x) {
            setDouble(parameterIndex, x);
        }
        override void setDouble(int parameterIndex, double x){
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            sqlite3_bind_double(stmt, parameterIndex, x);
            paramIsSet[parameterIndex - 1] = true;
        }
        override void setBoolean(int parameterIndex, bool x) {
            setLong(parameterIndex, x ? 1 : 0);
        }
        override void setLong(int parameterIndex, long x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            sqlite3_bind_int64(stmt, parameterIndex, x);
            paramIsSet[parameterIndex - 1] = true;
        }
        override void setUlong(int parameterIndex, ulong x) {
            // SQLite has no unsigned 64-bit type: a value above long.max is stored as the negative number with the
            // same bits, which getUlong reads back (README, #295)
            setLong(parameterIndex, cast(long)x);
        }
        override void setInt(int parameterIndex, int x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setUint(int parameterIndex, uint x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setShort(int parameterIndex, short x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setUshort(int parameterIndex, ushort x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setByte(int parameterIndex, byte x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setUbyte(int parameterIndex, ubyte x) {
            setLong(parameterIndex, cast(long)x);
        }
        override void setBytes(int parameterIndex, byte[] x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            if (x.ptr is null) {
                setNull(parameterIndex);
                return;
            }
            sqlite3_bind_blob(stmt, parameterIndex, cast(const (void *))x.ptr, cast(int)x.length, SQLITE_TRANSIENT);
            paramIsSet[parameterIndex - 1] = true;
        }
        override void setUbytes(int parameterIndex, ubyte[] x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            if (x.ptr is null) {
                setNull(parameterIndex);
                return;
            }
            sqlite3_bind_blob(stmt, parameterIndex, cast(const char *)x.ptr, cast(int)x.length, SQLITE_TRANSIENT);
            paramIsSet[parameterIndex - 1] = true;
        }
        /// Sent as text (`Decimal.toFixedString`); the server converts it to the column type.
        override void setDecimal(int parameterIndex, Decimal x) {
            setString(parameterIndex, x.toFixedString());
        }
        override void setString(int parameterIndex, string x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            if (x.ptr is null) {
                setNull(parameterIndex);
                return;
            }
            sqlite3_bind_text(stmt, parameterIndex, cast(const char *)x.ptr, cast(int)x.length, SQLITE_TRANSIENT);
            paramIsSet[parameterIndex - 1] = true;
        }

        /// Stored in UTC as `YYYY-MM-DD HH:MM:SS.fffffffZ` (the space form `setDateTime` writes, with a fraction
        /// of 7 digits), so the same instant reads back, and values written by `setSysTime` compare and sort as
        /// text among themselves (not with `setDateTime`'s); the value's own offset isn't kept, and the date and
        /// time getters read the UTC clock time (#225). Before ddbc 0.17 a local time was written without its
        /// offset.
        override void setSysTime(int parameterIndex, SysTime x) {
            import std.format : format;

            const utc = cast(DateTime) x.toUTC();
            setString(parameterIndex, format("%s %s.%07dZ", utc.date.toISOExtString(), utc.timeOfDay.toISOExtString(),
                    x.fracSecs.total!"hnsecs"));
        }

        /// Stored as text `YYYY-MM-DD HH:MM:SS`, which SQLite's date and time functions understand, in the form
        /// of `CURRENT_TIMESTAMP`. Before ddbc 0.15 it was `YYYYMMDDTHHMMSS`, which the getters still read (#201).
        override void setDateTime(int parameterIndex, DateTime x) {
            setString(parameterIndex, x.date.toISOExtString() ~ " " ~ x.timeOfDay.toISOExtString());
        }
        /// Stored as text `YYYY-MM-DD`, which SQLite's date functions understand. Before ddbc 0.15 it was
        /// `YYYYMMDD`, which the getters still read (#201).
        override void setDate(int parameterIndex, Date x) {
            setString(parameterIndex, x.toISOExtString());
        }
        /// Stored as text `HH:MM:SS`, which SQLite's date and time functions understand.
        override void setTime(int parameterIndex, TimeOfDay x) {
            setString(parameterIndex, x.toISOExtString());
        }
        override void setVariant(int parameterIndex, Variant x) {
            unqualify(x); // a const or immutable value (#238, #289)
            if (isNullVariant(x)) { // both forms of NULL: empty, as getVariant gives it, and Variant(null) (#229)
                setNull(parameterIndex);
                return;
            }
            if (auto d = x.peek!Decimal) {
                setDecimal(parameterIndex, *d);
                return;
            }
            if (x.convertsTo!long)
                setLong(parameterIndex, x.get!long);
            else if (x.convertsTo!ulong)
                setUlong(parameterIndex, x.get!ulong); // above long.max: the same bits (#295)
            else if (x.convertsTo!double)
                setDouble(parameterIndex, x.get!double);
            else if (x.convertsTo!(byte[]))
                setBytes(parameterIndex, x.get!(byte[]));
            else if (x.convertsTo!(ubyte[]))
                setUbytes(parameterIndex, x.get!(ubyte[]));
            else if (auto st = x.peek!SysTime)
                setSysTime(parameterIndex, *st); // not its toString form (#225)
            else if (x.convertsTo!DateTime)
                setDateTime(parameterIndex, x.get!DateTime);
            else if (x.convertsTo!Date)
                setDate(parameterIndex, x.get!Date);
            else if (x.convertsTo!TimeOfDay)
                setTime(parameterIndex, x.get!TimeOfDay);
            else
                setString(parameterIndex, x.toString());
        }
        override void setNull(int parameterIndex) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            sqlite3_bind_null(stmt, parameterIndex);
            paramIsSet[parameterIndex - 1] = true;
        }
        override void setNull(int parameterIndex, int sqlType) {
            setNull(parameterIndex);
        }

        override string toString() {
            return this.query;
        }

        /// Closes the result set of the last execution: it steps `stmt`, which is reset when the statement runs again
        /// or its parameters change, and freed by close() (use after free before, #243).
        override void closeResultSet() {
            if (resultSet !is null) {
                resultSet.onStatementClosed();
                resultSet = null;
                if (stmt !is null)
                    sqlite3_reset(stmt); // a statement in progress keeps its lock (SHARED for a read)
            }
        }
    }

    class SQLITEResultSet : ResultSetImpl {
        private SQLITEStatement stmt;
        private sqlite3_stmt * rs;
        ResultSetMetaData metadata;
        private bool closed;
        private int currentRowIndex;
        private ulong rowCount = 0;
        private int[string] columnMap;
        private bool lastIsNull;
        private int columnCount;

        private bool _last;
        private bool _first;

        // checks index, updates lastIsNull, returns column type
        int checkIndex(int columnIndex) {
            enforce!SQLException(columnIndex >= 1 && columnIndex <= columnCount, "Column index out of bounds: " ~ to!string(columnIndex));
            int res = sqlite3_column_type(rs, columnIndex - 1);
            lastIsNull = (res == SQLITE_NULL);
            return res;
        }

        void checkClosed() {
            if (closed)
                throw new SQLException("Result set is already closed");
        }

    public:

        void lock() {
            stmt.lock();
        }

        void unlock() {
            stmt.unlock();
        }

        this(SQLITEStatement stmt, sqlite3_stmt * rs, ResultSetMetaData metadata) {
            this.stmt = stmt;
            this.rs = rs;
            this.metadata = metadata;
            closed = false;
            // The column count cannot use sqlite3_data_count, because sqlite3_step has not yet been used with this result set.
            // Because there are not results ready to return, sqlite3_data_count will return 0 causing no columns to be mapped.
            this.columnCount = metadata.getColumnCount();
            for (int i=0; i<columnCount; i++) {
                columnMap[metadata.getColumnName(i + 1)] = i;
            }

            // Count how many rows were returned; an error ends the count (it looped forever before, #243)
            int countRows() {
                int res;
                while ((res = sqlite3_step(rs)) == SQLITE_ROW)
                    this.rowCount++;
                return res;
            }
            const res = stmt.runStep(countRows()); // the query runs here (#247)
            if (res != SQLITE_DONE) {
                string msg = "Error #" ~ to!string(res) ~ " while reading query result: "
                    ~ copyCString(sqlite3_errmsg(stmt.conn.getConnection()));
                sqlite3_reset(rs);
                throw stmt.conn.failure(msg);
            }
            sqlite3_reset(rs);

            currentRowIndex = -1;
            _first = true;
        }

        void onStatementClosed() {
            closed = true;
        }
        string decodeTextBlob(ubyte[] data) {
            char[] res = new char[data.length];
            foreach (i, ch; data) {
                res[i] = cast(char)ch;
            }
            return to!string(res);
        }

        // ResultSet interface implementation

        //Retrieves the number, types and properties of this ResultSet object's columns
        override ResultSetMetaData getMetaData() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return metadata;
        }

        /// Closing twice does nothing; closing a result the statement replaced by a newer one leaves the newer
        /// one open (#220).
        override void close() {
            if (closed)
                return;
            checkClosed();
            lock();
            scope(exit) unlock();
            if (stmt.resultSet is this)
                stmt.closeResultSet();
            closed = true;
        }
        override bool first() {
            checkClosed();
            lock();
            scope(exit) unlock();

            stmt.conn.checkTransaction(); // runs the query again
            currentRowIndex = 0;
            _first = true;
            _last = false;
            // Reset the query, in case other rows have been read already.
            sqlite3_reset(rs);

            // Actually read the first row.
            int res = stmt.runStep(sqlite3_step(rs)); // (another statement may have run meanwhile)
            if (res == SQLITE_DONE) {
                _last = true;
                columnCount = sqlite3_data_count(rs);
                return columnCount > 0;
            } else if (res == SQLITE_ROW) {
                columnCount = sqlite3_data_count(rs);
                return true;
            } else {
                string msg = "Error #" ~ to!string(res) ~ " while reading query result: " ~ copyCString(sqlite3_errmsg(stmt.conn.getConnection()));
                sqlite3_reset(rs);
                closed = true; // its position no longer matches the reset statement
                throw stmt.conn.failure(msg);
            }
        }
        override bool isFirst() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return _first;
        }
        override bool isLast() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return _last;
        }

        override bool next() {
            checkClosed();
            lock();
            scope(exit) unlock();

            if (_first) {
                _first = false;
                //writeln("next() first time invocation, columnCount=" ~ to!string(columnCount));
                //return columnCount > 0;
            }
            if (_last)
                return false; // stepping again would run the statement again (#243); first() restarts it
            if (currentRowIndex < 0)
                stmt.conn.checkTransaction(); // the statement starts again (the row count reset it)

            int res = stmt.runStep(sqlite3_step(rs)); // (another statement may have run meanwhile)
            if (res == SQLITE_DONE) {
                _last = true;
                columnCount = sqlite3_data_count(rs);
                //writeln("sqlite3_step = SQLITE_DONE columnCount=" ~ to!string(columnCount));
                // end of data
                return columnCount > 0; // why not just return false??
            } else if (res == SQLITE_ROW) {
                //writeln("sqlite3_step = SQLITE_ROW");
                // have a row
                currentRowIndex++;
                columnCount = sqlite3_data_count(rs);
                return true;
            } else {
                string msg = "Error #" ~ to!string(res) ~ " while reading query result: " ~ copyCString(sqlite3_errmsg(stmt.conn.getConnection()));
                sqlite3_reset(rs);
                closed = true; // its position no longer matches the reset statement
                throw stmt.conn.failure(msg);
            }
        }

        override int findColumn(string columnName) {
            checkClosed();
            lock();
            scope(exit) unlock();
            int * p = (columnName in columnMap);
            if (!p)
                throw new SQLException("Column " ~ columnName ~ " not found");
            return *p + 1;
        }

        /// The integer of a column as a `T`. SQLite's columns take any 64-bit integer, whatever their type: one that doesn't
        /// fit is an error, not another number (#317).
        private T narrowInteger(T)(int columnIndex) {
            const value = getLong(columnIndex);
            if (value < T.min || value > T.max)
                throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ ", "
                        ~ metadata.getColumnName(columnIndex) ~ ": " ~ to!string(value) ~ " doesn't fit in " ~ T.stringof);
            return cast(T) value;
        }

        override bool getBoolean(int columnIndex) {
            return getLong(columnIndex) != 0;
        }
        override ubyte getUbyte(int columnIndex) {
            return narrowInteger!ubyte(columnIndex);
        }
        override byte getByte(int columnIndex) {
            return narrowInteger!byte(columnIndex);
        }
        override short getShort(int columnIndex) {
            return narrowInteger!short(columnIndex);
        }
        override ushort getUshort(int columnIndex) {
            return narrowInteger!ushort(columnIndex);
        }
        override int getInt(int columnIndex) {
            return narrowInteger!int(columnIndex);
        }
        override uint getUint(int columnIndex) {
            return narrowInteger!uint(columnIndex);
        }
        override long getLong(int columnIndex) {
            checkClosed();
            checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            auto v = sqlite3_column_int64(rs, columnIndex - 1);
            return v;
        }
        override ulong getUlong(int columnIndex) {
            return cast(ulong)getLong(columnIndex); // the bits setUlong stored (#295)
        }
        override double getDouble(int columnIndex) {
            checkClosed();
            checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            auto v = sqlite3_column_double(rs, columnIndex - 1);
            return v;
        }
        override float getFloat(int columnIndex) {
            return cast(float)getDouble(columnIndex);
        }
        override byte[] getBytes(int columnIndex) {
            checkClosed();
            checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            const byte * bytes = cast(const byte *)sqlite3_column_blob(rs, columnIndex - 1);
            int len = sqlite3_column_bytes(rs, columnIndex - 1);
            byte[] res = new byte[len];
            for (int i=0; i<len; i++)
                res[i] = bytes[i];
            // an empty value is a non-null empty array, so that binding it again doesn't store a NULL (#239)
            return sqlite3_column_type(rs, columnIndex - 1) == SQLITE_NULL ? null : emptyNotNull(res);
        }
        override ubyte[] getUbytes(int columnIndex) {
            checkClosed();
            checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            const ubyte * bytes = cast(const ubyte *)sqlite3_column_blob(rs, columnIndex - 1);
            int len = sqlite3_column_bytes(rs, columnIndex - 1);
            ubyte[] res = new ubyte[len];
            for (int i=0; i<len; i++)
                res[i] = bytes[i];
            // an empty value is a non-null empty array, so that binding it again doesn't store a NULL (#239)
            return sqlite3_column_type(rs, columnIndex - 1) == SQLITE_NULL ? null : emptyNotNull(res);
        }
        override string getString(int columnIndex) {
            checkClosed();
            checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            const char * bytes = cast(const char *)sqlite3_column_text(rs, columnIndex - 1);
            int len = sqlite3_column_bytes(rs, columnIndex - 1);
            char[] res = new char[len];
            for (int i=0; i<len; i++)
                res[i] = bytes[i];
            if (lastIsNull)
                return null;
            // empty text as a non-null string: setString binds a null one as NULL (#229, as for bytes in #239)
            return cast(string) emptyNotNull(res);
        }

        /// NULL and empty text read as `SysTime.init` (#226).
        override SysTime getSysTime(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock(); // the whole getter: getString sets lastIsNull, read below
            immutable string s = getString(columnIndex);
            if (lastIsNull || s.length == 0)
                return SysTime.init;
            try
                return parseSqliteTimestamp(s).toSysTime(); // also YYYYMMDD, before ddbc 0.15 (#201, #225)
            catch (Exception e)
                throw new SQLException("Cannot convert '" ~ s ~ "' to SysTime");
        }

        /// NULL and empty text read as `DateTime.init` (#226).
        override DateTime getDateTime(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock(); // the whole getter: getString sets lastIsNull, read below
            string s = getString(columnIndex);
            if (lastIsNull || s.length == 0)
                return DateTime.init;
            try
                return parseSqliteTimestamp(s).written; // also YYYYMMDD, before ddbc 0.15 (#201, #225)
            catch (Exception e)
                throw new SQLException("Cannot convert '" ~ s ~ "' to DateTime");
        }
        /// NULL and empty text read as `Date.init`.
        override Date getDate(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock(); // the whole getter: getString sets lastIsNull, read below
            string s = getString(columnIndex);
            Date dt;
            if (lastIsNull || s.length == 0)
                return dt;
            // the date of a date or timestamp, as written (#201, #225); a time of day alone has no date
            SqliteTimestamp t;
            try
                t = parseSqliteTimestamp(s);
            catch (Exception e)
                throw new SQLException("Cannot convert string to Date - " ~ s);
            if (!t.hasDate)
                throw new SQLException("Cannot convert string to Date - " ~ s);
            return t.date;
        }
        /// NULL and empty text read as `TimeOfDay.init`.
        override TimeOfDay getTime(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock(); // the whole getter: getString sets lastIsNull, read below
            string s = getString(columnIndex);
            TimeOfDay dt;
            if (lastIsNull || s.length == 0)
                return dt;
            // the time of a time or timestamp, as written; a date alone has no time of day (#201, #225)
            SqliteTimestamp t;
            try
                t = parseSqliteTimestamp(s, true); // also HHMMSS, how setTime wrote times before ddbc 0.14.2
            catch (Exception e)
                throw new SQLException("Cannot convert string to TimeOfDay - " ~ s);
            if (!t.hasTime)
                throw new SQLException("Cannot convert string to TimeOfDay - " ~ s);
            return t.time;
        }

        override Variant getVariant(int columnIndex) {
            checkClosed();
            int type = checkIndex(columnIndex);
            lock();
            scope(exit) unlock();
            Variant v;
            if (lastIsNull)
                return v; // a NULL is an empty Variant, in every driver (#229)
            switch (type) {
                case SQLITE_INTEGER:
                    v = getLong(columnIndex);
                    break;
                case SQLITE_FLOAT:
                    v = getDouble(columnIndex);
                    break;
                case SQLITE3_TEXT:
                    v = getString(columnIndex);
                    break;
                case SQLITE_BLOB:
                    v = getUbytes(columnIndex);
                    break;
                default:
                    break;
            }
            return v;
        }
        override bool wasNull() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return lastIsNull;
        }
        override bool isNull(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(columnIndex);
            return lastIsNull;
        }

        //Retrieves the Statement object that produced this ResultSet object.
        override Statement getStatement() {
            checkClosed();
            lock();
            scope(exit) unlock();
            return stmt;
        }

        //Retrieves the current row number
        override int getRow() {
            checkClosed();
            lock();
            scope(exit) unlock();
            if (currentRowIndex <0)
                return 0;
            return currentRowIndex + 1;
        }

        //Retrieves the fetch size for this ResultSet object.
        override ulong getFetchSize() {
            return this.rowCount;
        }
    }

    class SQLITEDriver : Driver {
        // helper function
        public static string generateUrl(string dbname) {
            return "sqlite:" ~ dbname;
	    }

        public static string[string] setUserAndPassword(string username, string password) {
            string[string] params;
            params["user"] = username;
            params["password"] = password;
            return params;
        }

	    override ddbc.core.Connection connect(string url, string[string] params) {
            return new SQLITEConnection(url, params);
        }
    }

    // unittest {
    //     if (SQLITE_TESTS_ENABLED) {

    //         import std.conv;
    //         DataSource ds = createUnitTestSQLITEDataSource();
    //         //writeln("trying to open connection");
    //         auto conn = ds.getConnection();
    //         //writeln("connection is opened");
    //         assert(conn !is null);
    //         scope(exit) conn.close();
    //         {
    //             //writeln("dropping table");
    //             Statement stmt = conn.createStatement();
    //             scope(exit) stmt.close();
    //             stmt.executeUpdate("DROP TABLE IF EXISTS t1");
    //         }
    //         {
    //             //writeln("creating table");
    //             Statement stmt = conn.createStatement();
    //             scope(exit) stmt.close();
    //             stmt.executeUpdate("CREATE TABLE IF NOT EXISTS t1 (id INTEGER PRIMARY KEY, name VARCHAR(255) NOT NULL, flags int null)");
    //         }
    //         {
    //             //writeln("populating table");
    //             PreparedStatement stmt = conn.prepareStatement("INSERT INTO t1 (name) VALUES ('test1')");
    //             scope(exit) stmt.close();
    //             Variant id = 0;
    //             assert(stmt.executeUpdate(id) == 1);
    //             assert(id.get!long > 0);
    //         }
    //         {
    //             //writeln("populating table");
    //             PreparedStatement stmt = conn.prepareStatement("INSERT INTO t1 (name) VALUES ('test2')");
    //             scope(exit) stmt.close();
    //             Variant id = 0;
    //             assert(stmt.executeUpdate(id) == 1);
    //             assert(id.get!long > 0);
    //         }
    //         {
    //             //writeln("reading table");
    //             Statement stmt = conn.createStatement();
    //             scope(exit) stmt.close();
    //             ResultSet rs = stmt.executeQuery("SELECT id, name, flags FROM t1");
    //             assert(rs.getMetaData().getColumnCount() == 3);
    //             assert(rs.getMetaData().getColumnName(1) == "id");
    //             assert(rs.getMetaData().getColumnName(2) == "name");
    //             assert(rs.getMetaData().getColumnName(3) == "flags");
    //             scope(exit) rs.close();
    //             //writeln("id" ~ "\t" ~ "name");
    //             while (rs.next()) {
    //                 long id = rs.getLong(1);
    //                 string name = rs.getString(2);
    //                 assert(rs.isNull(3));
    //                 //writeln("" ~ to!string(id) ~ "\t" ~ name);
    //             }
    //         }
    //         {
    //             //writeln("reading table with parameter id=1");
    //             PreparedStatement stmt = conn.prepareStatement("SELECT id, name, flags FROM t1 WHERE id = ?");
    //             scope(exit) stmt.close();
    //             assert(stmt.getMetaData().getColumnCount() == 3);
    //             assert(stmt.getMetaData().getColumnName(1) == "id");
    //             assert(stmt.getMetaData().getColumnName(2) == "name");
    //             assert(stmt.getMetaData().getColumnName(3) == "flags");
    //             stmt.setLong(1, 1);
    //             {
    //                 ResultSet rs = stmt.executeQuery();
    //                 scope(exit) rs.close();
    //                 //writeln("id" ~ "\t" ~ "name");
    //                 while (rs.next()) {
    //                     long id = rs.getLong(1);
    //                     string name = rs.getString(2);
    //                     assert(rs.isNull(3));
    //                     //writeln("" ~ to!string(id) ~ "\t" ~ name);
    //                 }
    //             }
    //             //writeln("changing parameter id=2");
    //             stmt.setLong(1, 2);
    //             {
    //                 ResultSet rs = stmt.executeQuery();
    //                 scope(exit) rs.close();
    //                 //writeln("id" ~ "\t" ~ "name");
    //                 while (rs.next()) {
    //                     long id = rs.getLong(1);
    //                     string name = rs.getString(2);
    //                     //writeln("" ~ to!string(id) ~ "\t" ~ name);
    //                 }
    //             }
    //         }
    //     }
    // }

    version (unittest) {
        /// A connection to a new database file in the temporary directory (two connections can share it).
        private SQLITEConnection openTestFile(string path, string[string] params = null) {
            return new SQLITEConnection("sqlite:" ~ path, params);
        }

        private string testFilePath(string name) {
            import std.file : exists, remove, tempDir;
            import std.path : buildPath;
            import std.process : thisProcessID;
            import std.random : uniform;
            string path = buildPath(tempDir(), "ddbc-" ~ name ~ "-" ~ to!string(thisProcessID) ~ "-"
                ~ to!string(uniform(0, int.max)) ~ ".sqlite");
            if (exists(path))
                collectException(remove(path));
            return path;
        }
    }

    // A failed statement can be closed, and closing the connection afterwards doesn't finalize it again (#243).
    unittest {
        auto conn = new SQLITEConnection("sqlite::memory:", null);
        Statement stmt = conn.createStatement();
        stmt.executeUpdate("CREATE TABLE t (id INTEGER PRIMARY KEY)");
        stmt.executeUpdate("INSERT INTO t VALUES (1)");
        bool failed;
        try
            stmt.executeUpdate("INSERT INTO t VALUES (1)"); // UNIQUE constraint
        catch (SQLException e)
            failed = true;
        assert(failed);
        stmt.executeUpdate("INSERT INTO t VALUES (2)"); // the same statement works again
        PreparedStatement ps = conn.prepareStatement("INSERT INTO t VALUES (?)");
        ps.setInt(1, 2);
        failed = false;
        try
            ps.executeUpdate();
        catch (SQLException e)
            failed = true;
        assert(failed);
        ps.close();
        PreparedStatement q = conn.prepareStatement("SELECT id FROM t");
        ResultSet earlier = q.executeQuery();
        ResultSet open = q.executeQuery();
        failed = false;
        try
            earlier.next(); // the statement ran again: the earlier result set is closed
        catch (SQLException e)
            failed = true;
        assert(failed);
        q.close();
        failed = false;
        try
            open.next(); // stepped the finalized statement before
        catch (SQLException e)
            failed = true;
        assert(failed);
        conn.close(); // finalized ps and stmt's statement twice before: a crash
    }

    // A query that fails while its rows are counted throws instead of looping forever (#243).
    unittest {
        auto conn = new SQLITEConnection("sqlite::memory:", null);
        scope (exit)
            conn.close();
        Statement stmt = conn.createStatement();
        scope (exit)
            stmt.close();
        bool failed;
        try
            stmt.executeQuery("SELECT abs(-9223372036854775808)"); // integer overflow at run time
        catch (SQLException e)
            failed = true;
        assert(failed);
        ResultSet rs = stmt.executeQuery("SELECT 1");
        assert(rs.next() && rs.getInt(1) == 1);
        assert(!rs.next());
        assert(!rs.next()); // stays at the end: stepping again would run the query again
        assert(rs.first() && rs.getInt(1) == 1);

        // a statement that returns a row run through executeUpdate doesn't stay in progress and block COMMIT
        if (sqlite3_libversion_number() >= 3_035_000) { // RETURNING
            stmt.executeUpdate("CREATE TABLE r (id INTEGER PRIMARY KEY)");
            conn.setAutoCommit(false);
            Variant id;
            assert(stmt.executeUpdate("INSERT INTO r VALUES (5) RETURNING id", id) == 1);
            assert(id == 5L);
            conn.commit();
            conn.setAutoCommit(true);
        }
    }

    // SQLITE_BUSY while counting rows fails at once (it spun and counted millions of rows before); busy_timeout
    // makes a connection wait for another one's lock (#243).
    unittest {
        import std.file : remove;
        string path = testFilePath("busy");
        scope (exit)
            collectException(remove(path)); // don't hide a failed assertion (Windows keeps open files)
        auto writer = openTestFile(path);
        auto reader = openTestFile(path);
        scope (exit) {
            reader.close();
            writer.close();
        }
        Statement w = writer.createStatement();
        scope (exit)
            w.close();
        w.executeUpdate("CREATE TABLE t (id INTEGER)");
        w.executeUpdate("INSERT INTO t VALUES (1)");
        Statement r = reader.createStatement();
        scope (exit)
            r.close();
        r.executeQuery("SELECT id FROM t").close(); // loads the schema: the next prepare doesn't need a lock
        w.executeUpdate("BEGIN EXCLUSIVE"); // keeps readers out (rollback journal)
        bool failed;
        try
            r.executeQuery("SELECT id FROM t");
        catch (SQLException e) {
            failed = true;
            assert(e.msg.canFind("while reading query result"), e.msg); // in the row count, not the prepare
        }
        assert(failed);
        w.executeUpdate("COMMIT");
        ResultSet rs = r.executeQuery("SELECT id FROM t");
        assert(rs.next() && rs.getInt(1) == 1 && !rs.next());

        foreach (bad; ["5s", "-5"]) {
            bool rejected;
            try
                openTestFile(path, ["busy_timeout": bad]);
            catch (SQLException e)
                rejected = true;
            assert(rejected, bad);
        }

        auto patient = openTestFile(path, ["busy_timeout": "5000"]);
        scope (exit)
            patient.close();
        Statement p = patient.createStatement();
        scope (exit)
            p.close();
        ResultSet timeout = p.executeQuery("PRAGMA busy_timeout");
        assert(timeout.next() && timeout.getInt(1) == 5000);
    }

    // After SQLite rolls a transaction back by itself (here SQLITE_FULL), statements and commit() refuse instead of
    // running in auto-commit mode; rollback() starts a new transaction (#243, #241).
    unittest {
        auto conn = new SQLITEConnection("sqlite::memory:", null);
        scope (exit)
            conn.close();
        Statement stmt = conn.createStatement();
        scope (exit)
            stmt.close();
        stmt.executeUpdate("CREATE TABLE t (id INTEGER, b BLOB)");
        stmt.executeUpdate("PRAGMA max_page_count = 5");
        conn.setAutoCommit(false);
        stmt.executeUpdate("INSERT INTO t VALUES (1, x'01')");
        bool failed;
        try
            stmt.executeUpdate("INSERT INTO t VALUES (2, zeroblob(100000))"); // SQLITE_FULL: SQLite rolls back
        catch (SQLException e) {
            failed = true;
            assert(e.msg.canFind("SQLite rolled back the transaction"), e.msg);
        }
        assert(failed);
        bool refused(void delegate() action) {
            try
                action();
            catch (SQLException e)
                return e.msg.canFind("SQLite rolled back the transaction");
            return false;
        }
        assert(refused({ stmt.executeUpdate("INSERT INTO t VALUES (3, x'03')"); }));
        assert(refused({ conn.commit(); }));
        assert(refused({ conn.setAutoCommit(true); }));
        conn.rollback();
        stmt.executeUpdate("INSERT INTO t VALUES (4, x'04')");
        conn.rollback(); // still in a transaction: undoes it
        conn.setAutoCommit(true);
        ResultSet rs = stmt.executeQuery("SELECT count(*) FROM t");
        assert(rs.next() && rs.getInt(1) == 0);
    }

    shared static this() {
        // register SQLiteDriver
        import ddbc.common;
        DriverFactory.registerDriverFactory("sqlite", delegate() { return new SQLITEDriver(); });
    }

    // Drivers register once per process (#269): a factory the application sets stays in place when a thread starts.
    // With a per-thread module constructor (`__gshared static this()`), the new thread registered the default again.
    unittest {
        import core.atomic : atomicLoad, atomicOp;
        import core.thread : Thread;
        import ddbc.common : DriverFactory;

        static shared int calls;
        DriverFactory.registerDriverFactory("sqlite", delegate() {
            atomicOp!"+="(calls, 1);
            return cast(Driver) new SQLITEDriver();
        });
        scope(exit) DriverFactory.registerDriverFactory("sqlite", delegate() { return cast(Driver) new SQLITEDriver(); });
        auto t = new Thread({ DriverFactory.createDriver("sqlite"); });
        t.start();
        t.join();
        assert(atomicLoad(calls) == 1, "the new thread didn't use the application's factory");
    }

}
