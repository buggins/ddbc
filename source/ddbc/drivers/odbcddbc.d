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
 * Author:   Raphael Ungricht
 */

module ddbc.drivers.odbcddbc;

import std.algorithm;
import std.conv;
import std.datetime : Date, DateTime, TimeOfDay;
import std.datetime.date;
import std.datetime.systime;
import std.datetime.timezone : UTC;
import core.time : Duration;
import std.exception : enforce;
static if (__traits(compiles, (){ import std.logger; } )) {
    import std.logger;
} else {
    import std.experimental.logger;
}

import std.stdio;
import std.string;
import std.variant;
import core.sync.mutex;
import std.traits;
import ddbc.common;
import ddbc.core;
import ddbc.drivers.utils : emptyNotNull, isNullVariant, QueryTimeoutProperty, unqualify;

version (USE_ODBC)
{
    pragma(msg, "DDBC will use ODBC driver");

    // version (unittest)
    // {

    //     /// change to false to disable tests on real ODBC server
    //     immutable bool ODBC_TESTS_ENABLED = false;

    //     static if (ODBC_TESTS_ENABLED)
    //     {

    //         /// use this data source for tests

    //         DataSource createUnitTestODBCDataSource()
    //         {
    //             //import std.file : read;
    //             //cast(string) read("test_connection.txt");

    //             string url = "ddbc:odbc://localhost,1433?user=SA,password=bbk4k77JKH88g54,driver=FreeTDS";

    //             return createConnectionPool(url);
    //         }
    //     }
    // }

    // The etc.c.odbc.* modules are deprecated and due for removal in Feb 2022
    // https://dlang.org/phobos/etc_c_odbc_sql.html
    // We should now use the odbc dub package instead
    import odbc.sql;
    import odbc.sqlext;
    import odbc.sqltypes;

    // Functions with `SQLLEN`/`SQLULEN` arguments, declared with the types of the ODBC headers. These are
    // 64-bit in 64-bit ODBC (Windows and unixODBC), but the odbc package (1.0.0) declares them as 32-bit
    // `SQLINTEGER`, or as `SQLUINTEGER`, which it defines as `ushort`. A driver then writes 8 bytes into a
    // 4-byte variable (SQLRowCount), or, on 64-bit Windows where these arguments are passed on the stack,
    // reads garbage in their upper bits. These declarations shadow the imported ones within this module.
    private extern (Windows) SQLRETURN SQLBindParameter(SQLHSTMT hstmt, SQLUSMALLINT ipar, SQLSMALLINT fParamType,
            SQLSMALLINT fCType, SQLSMALLINT fSqlType, size_t cbColDef, SQLSMALLINT ibScale,
            SQLPOINTER rgbValue, ptrdiff_t cbValueMax, ptrdiff_t* pcbValue) nothrow @nogc;
    // ditto
    private extern (Windows) SQLRETURN SQLRowCount(SQLHSTMT StatementHandle, ptrdiff_t* RowCount) nothrow @nogc;
    // ditto
    private extern (Windows) SQLRETURN SQLGetData(SQLHSTMT StatementHandle, SQLUSMALLINT ColumnNumber,
            SQLSMALLINT TargetType, SQLPOINTER TargetValue, ptrdiff_t BufferLength,
            ptrdiff_t* StrLen_or_Ind) nothrow @nogc;

    // A non-null pointer for empty binary parameters: some drivers reject a null value pointer.
    private __gshared ubyte[1] emptyParameterData;

    // SQL_TIMESTAMP_STRUCT as in the ODBC headers. The odbc package (1.0.0) declares `fraction` as
    // `SQLUINTEGER`, which it defines as `ushort`, so its struct has 14 bytes instead of 16: a driver
    // reading or writing a timestamp went 2 bytes past the variable, and the fraction lost its upper
    // bits. This declaration shadows the imported one within this module.
    private struct SQL_TIMESTAMP_STRUCT
    {
        SQLSMALLINT year;
        SQLUSMALLINT month;
        SQLUSMALLINT day;
        SQLUSMALLINT hour;
        SQLUSMALLINT minute;
        SQLUSMALLINT second;
        uint fraction; // nanoseconds
    }

    static assert(SQL_TIMESTAMP_STRUCT.sizeof == 16);

    // SQL Server's DATETIMEOFFSET (msodbcsql.h). Read as SQL_C_TYPE_TIMESTAMP, the driver converts it
    // to the client's local time zone; its own C type, which keeps the offset, needs ODBC 3.80. So it
    // is read as text, `yyyy-mm-dd hh:mm:ss[.fffffff] {+|-}hh:mm`.
    private enum short SQL_SS_TIMESTAMPOFFSET = -155;

    /// A timestamp as SQL Server writes it, as the native driver's `getString` gives it (#208):
    /// `YYYY-MM-DD HH:MM:SS[.f]`, with `digits` fraction digits (the column's scale: 7 for datetime2,
    /// 3 for datetime, 0 for smalldatetime; at most 7, SysTime's resolution), and ` ±HH:MM` for a
    /// DATETIMEOFFSET (`offset` given). `digits` 0 with a fraction (a driver that doesn't report the
    /// scale) writes the fraction without trailing zeros. Years outside 0001-9999 (other databases)
    /// come in ISO's extended form, e.g. `-0043-03-15`.
    private string sqlServerTimestampText(DateTime dt, Duration fraction, int digits, const(Duration)* offset = null)
    {
        import std.format : format;
        import std.string : stripRight;

        string text = dt.date.toISOExtString() ~ " " ~ dt.timeOfDay.toISOExtString();
        long value = fraction.total!"hnsecs";
        if (digits > 0) {
            if (digits > 7)
                digits = 7;
            foreach (i; digits .. 7)
                value /= 10;
            text ~= format(".%0*d", digits, value);
        } else if (value != 0)
            text ~= "." ~ format("%07d", value).stripRight("0"); // the scale unknown: the digits there are
        if (offset !is null) {
            const minutes = offset.total!"minutes";
            const abs = minutes < 0 ? -minutes : minutes;
            text ~= format(" %s%02d:%02d", minutes < 0 ? "-" : "+", abs / 60, abs % 60);
        }
        return text;
    }

    unittest
    {
        import core.time : dur, hnsecs;

        const dt = DateTime(2026, 11, 23, 12, 34, 56);
        assert(sqlServerTimestampText(dt, hnsecs(1_234_567), 7) == "2026-11-23 12:34:56.1234567");
        assert(sqlServerTimestampText(dt, hnsecs(1_234_567), 3) == "2026-11-23 12:34:56.123");
        assert(sqlServerTimestampText(dt, hnsecs(0), 0) == "2026-11-23 12:34:56"); // datetime2(0), smalldatetime
        assert(sqlServerTimestampText(dt, hnsecs(50_000), 7) == "2026-11-23 12:34:56.0050000");
        const plus = dur!"minutes"(60), minus = dur!"minutes"(-330);
        assert(sqlServerTimestampText(dt, hnsecs(0), 0, &plus) == "2026-11-23 12:34:56 +01:00");
        assert(sqlServerTimestampText(dt, hnsecs(0), 0, &minus) == "2026-11-23 12:34:56 -05:30");
        // a scale of 0 with a fraction: the driver didn't report the scale
        assert(sqlServerTimestampText(dt, hnsecs(1_250_000), 0) == "2026-11-23 12:34:56.125");
        // the limits of SQL Server's range, and beyond (other databases)
        assert(sqlServerTimestampText(DateTime(1, 1, 1), hnsecs(0), 7) == "0001-01-01 00:00:00.0000000");
        assert(sqlServerTimestampText(DateTime(9999, 12, 31, 23, 59, 59), hnsecs(9_999_999), 7)
                == "9999-12-31 23:59:59.9999999");
        assert(sqlServerTimestampText(DateTime(-43, 3, 15), hnsecs(0), 0) == "-0043-03-15 00:00:00");
    }

    /// Parses DATETIMEOFFSET text into a SysTime in a time zone with the value's offset.
    /// Throws: `DateTimeException` or `ConvException` if the text has another format.
    private SysTime parseDateTimeOffset(string text)
    {
        import core.time : hnsecs, minutes;
        import std.ascii : isDigit;
        import std.datetime.date : DateTimeException;
        import std.datetime.timezone : SimpleTimeZone;
        import std.string : lastIndexOf;

        const space = text.lastIndexOf(' ');
        if (space < 19 || text[10] != ' ' || text.length - space != 7
                || (text[space + 1] != '+' && text[space + 1] != '-') || text[space + 4] != ':'
                || !isDigit(text[space + 2]) || !isDigit(text[space + 3])
                || !isDigit(text[space + 5]) || !isDigit(text[space + 6]))
            throw new DateTimeException("Invalid DATETIMEOFFSET text: " ~ text);
        auto dt = DateTime.fromISOExtString(text[0 .. 10] ~ "T" ~ text[11 .. 19]);
        long fraction = 0; // hnsecs
        const digits = text[19 .. space];
        if (digits.length > 0) {
            if (digits[0] != '.' || digits.length < 2 || digits.length > 8 || !digits[1 .. $].all!isDigit)
                throw new DateTimeException("Invalid DATETIMEOFFSET text: " ~ text);
            fraction = to!long(digits[1 .. $]);
            foreach (i; digits.length - 1 .. 7)
                fraction *= 10;
        }
        const offset = to!int(text[space + 2 .. space + 4]) * 60 + to!int(text[space + 5 .. $]);
        auto zone = new immutable SimpleTimeZone(minutes(text[space + 1] == '-' ? -offset : offset));
        return SysTime(dt, hnsecs(fraction), zone);
    }

    /// Parses `hh:mm:ss` with optional fractional digits, which are dropped: SQL Server's `time`
    /// (SQL_SS_TIME2) is read as text such as `23:59:58.1234567`. Trailing blanks (CHAR columns) are
    /// ignored.
    /// Throws: `DateTimeException` if the text has another format.
    private TimeOfDay parseTimeText(string text)
    {
        import std.ascii : isDigit;
        import std.datetime.date : DateTimeException;
        import std.string : stripRight;

        text = text.stripRight(" ");

        if (text.length < 8 || (text.length > 8 && (text[8] != '.' || text.length == 9
                || !text[9 .. $].all!isDigit)))
            throw new DateTimeException("Invalid time text: " ~ text);
        return TimeOfDay.fromISOExtString(text[0 .. 8]);
    }

    /// Parses `yyyy-mm-dd`, optionally followed by a space or `T` and a time: anything after the space
    /// or `T` is ignored, not checked.
    /// Throws: `DateTimeException` if the text has another format.
    private Date parseDateText(string text)
    {
        import std.datetime.date : DateTimeException;

        if (text.length < 10 || (text.length > 10 && text[10] != ' ' && text[10] != 'T'))
            throw new DateTimeException("Invalid date text: " ~ text);
        return Date.fromISOExtString(text[0 .. 10]);
    }

    unittest
    {
        import std.exception : assertThrown;

        assert(parseDateText("2026-11-23") == Date(2026, 11, 23));
        assert(parseDateText("2026-11-23 12:34:56 +02:00") == Date(2026, 11, 23));
        assert(parseDateText("2026-11-23T12:34:56") == Date(2026, 11, 23));
        assertThrown(parseDateText("2026-11-2"));
        assertThrown(parseDateText("2026-11-23X"));
        assertThrown(parseDateText("2026-13-01"));
        assertThrown(parseDateText("noon"));
    }

    unittest
    {
        import std.exception : assertThrown;

        assert(parseTimeText("23:59:58") == TimeOfDay(23, 59, 58));
        assert(parseTimeText("07:05:00.1234567") == TimeOfDay(7, 5, 0));
        assertThrown(parseTimeText("7:05:00"));
        assertThrown(parseTimeText("07:05:00."));
        assertThrown(parseTimeText("07:05:00.12a"));
        assert(parseTimeText("07:05:00  ") == TimeOfDay(7, 5, 0)); // CHAR(10)
        assertThrown(parseTimeText(" 07:05:00"));
        assertThrown(parseTimeText("24:00:00"));
    }

    unittest
    {
        import core.time : hnsecs, hours, minutes;
        import std.exception : assertThrown;

        auto t = parseDateTimeOffset("2026-11-23 12:34:56.1234567 +02:00");
        assert(t == SysTime(DateTime(2026, 11, 23, 10, 34, 56), hnsecs(1234567), UTC()));
        assert(t.utcOffset == hours(2));
        assert(parseDateTimeOffset("2026-11-23 12:34:56 -03:30")
                == SysTime(DateTime(2026, 11, 23, 16, 4, 56), UTC()));
        assert(parseDateTimeOffset("2026-11-23 12:34:56.5 +00:00").fracSecs == hnsecs(5_000_000));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56"));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56. +02:00"));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56.123456789 +02:00"));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56 02:00:0"));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56.-5 +02:00"));
        assertThrown(parseDateTimeOffset("2026-11-23X12:34:56 +02:00"));
        assertThrown(parseDateTimeOffset("2026-11-23 12:34:56 +-2:00"));
    }

    /*private SQLRETURN check(lazy SQLRETURN fn, SQLHANDLE h, SQLSMALLINT t,
            string file = __FILE__, size_t line = __LINE__)
    {
        SQLRETURN e = fn();
        if (e != SQL_SUCCESS && e != SQL_SUCCESS_WITH_INFO && e != SQL_NO_DATA)
        {
            extractError(fn.stringof, h, t, file, line);
        }
        return e;
    }*/

    private SQLRETURN check(alias fn, string file = __FILE__, size_t line = __LINE__)(
            SQLHANDLE h, SQLSMALLINT t, Parameters!fn args)
    {
        import std.typecons;

        enum RetVals
        {
            SQL_SUCCESS = 0,
            SQL_SUCCESS_WITH_INFO = 1,
            SQL_NO_DATA = 100,
            SQL_ERROR = (-1),
            SQL_INVALID_HANDLE = (-2),
            SQL_STILL_EXECUTING = 2,
            SQL_NEED_DATA = 99
        }

        SQLRETURN retval = fn(args);

        debug
        {
            if(retval < 0) {
                errorf("%s(%s) : %s", fullyQualifiedName!fn, format("%(%s%|, %)", tuple(args)), cast(RetVals) retval);
            } else {
                //tracef("%s(%s) : %s", fullyQualifiedName!fn, format("%(%s%|, %)", tuple(args)), cast(RetVals) retval);
            }
        }


        if (retval != SQL_SUCCESS && retval != SQL_SUCCESS_WITH_INFO && retval != SQL_NO_DATA)
        {
            extractError(fullyQualifiedName!fn, h, t, file, line);
        }
        return retval;
    }

    import std.functional : partial;

    alias checkenv = partial!(check, SQL_HANDLE_ENV);

    /// A failed ODBC call: the text of its diagnostic records, and the first record's SQLSTATE and native error code.
    private class ODBCError : Exception
    {
        string sqlState;
        int nativeCode;

        this(string msg, string sqlState, int nativeCode, string file, size_t line)
        {
            super(msg, file, line);
            this.sqlState = sqlState;
            this.nativeCode = nativeCode;
        }
    }

    private void extractError(string fn, SQLHANDLE handle, SQLSMALLINT type, string file, size_t line)
    {
        short i = 0;
        SQLINTEGER errorCode;
        SQLCHAR[7] state;
        SQLCHAR[1024] msg;
        SQLSMALLINT textLen;
        SQLRETURN ret;

        string message, firstState;
        int firstCode;
        do
        {
            ret = SQLGetDiagRec(type, handle, ++i, state.ptr, &errorCode,
                    msg.ptr, msg.length.to!short, &textLen);
            if (SQL_SUCCEEDED(ret))
            {
                import std.format;
                message ~= format("\n\t%s:%d:%d\t%s", fromStringz(state.ptr),
                        cast(int) i, errorCode, fromStringz(msg.ptr)).idup;
                if (i == 1)
                {
                    firstState = fromStringz(cast(char*) state.ptr).idup;
                    firstCode = errorCode;
                }
            }
        }
        while (SQL_SUCCEEDED(ret)); // SQL_SUCCESS_WITH_INFO: a message longer than the buffer, cut
        //debug stderr.writefln("%s:%s:%s %s", file, line, fn, message);
        throw new ODBCError(message, firstState, firstCode, file, line);
    }

    /**
     * The `SQLException` for a failure, with `msg`: for an ODBC call's error, its SQLSTATE and native error code,
     * classified by the SQLSTATE (#246: class 40 → transaction rollback, class 08 → connection, HYT00/HYT01 →
     * timeout); an `SQLException` keeps its class, SQLSTATE and code. HY008 (operation canceled, after
     * `Statement.cancel()`) becomes 57014, as in the other drivers (#247).
     */
    private SQLException odbcError(Throwable e, string msg)
    {
        auto odbc = cast(ODBCError) e;
        if (odbc !is null && odbc.sqlState == "HY008")
            return makeSQLException(msg, "57014", odbc.nativeCode, SQLErrorKind.other, e, e.file, e.line);
        if (odbc !is null)
            return makeSQLException(msg, odbc.sqlState, odbc.nativeCode, kindOfSqlState(odbc.sqlState), e,
                    e.file, e.line);
        if (auto sql = cast(SQLException) e)
            return withMessage(sql, msg);
        return new SQLException(msg, e, e.file, e.line);
    }

    unittest
    {
        auto cancelled = odbcError(new ODBCError("cancel", "HY008", 0, __FILE__, __LINE__), "cancel");
        assert(typeid(cancelled) == typeid(SQLException) && cancelled.getSQLState() == "57014");
        auto e = odbcError(new ODBCError("\n\t40001:1:1205\tdeadlock victim", "40001", 1205, __FILE__, __LINE__),
                "deadlock - while execution of query UPDATE t");
        assert(cast(SQLTransactionRollbackException) e && e.getSQLState() == "40001" && e.getErrorCode() == 1205);
        assert(cast(SQLTimeoutException) odbcError(new ODBCError("timeout", "HYT00", 0, __FILE__, __LINE__), "t"));
        assert(cast(SQLNonTransientConnectionException) odbcError(new ODBCError("link", "08S01", 0, __FILE__,
                __LINE__), "link failure"));
        auto inner = odbcError(new ODBCError("syntax", "42000", 102, __FILE__, __LINE__), "syntax");
        assert(typeid(inner) == typeid(SQLException) && inner.getSQLState() == "42000" && inner.getErrorCode() == 102);
        e = odbcError(e, "deadlock - while executing the batch"); // wrapped again: the class stays
        assert(cast(SQLTransactionRollbackException) e && e.getErrorCode() == 1205);
    }

    // The SQLSTATEs of the diagnostic records of `handle` (after a call failed).
    private string[] diagStates(SQLHANDLE handle, SQLSMALLINT type)
    {
        string[] states;
        for (short i = 1;; i++)
        {
            SQLCHAR[6] state; // 5 characters and a NUL
            SQLINTEGER errorCode;
            SQLSMALLINT textLen;
            if (!SQL_SUCCEEDED(SQLGetDiagRec(type, handle, i, state.ptr, &errorCode, null, 0, &textLen)))
                return states;
            states ~= fromStringz(cast(char*) state.ptr).idup;
        }
    }

    // Whether an SQLSTATE means that a call failed itself, rather than a statement it ran: a connection
    // error (08xxx), a driver manager error (IMxxx), a function sequence error or a timeout.
    private bool isCallFailure(string state)
    {
        return state.startsWith("08") || state.startsWith("IM") || state == "HY010" || state == "HYT00"
            || state == "HYT01";
    }

    enum Namedd
    {
        SQL_C_BINARY = SQL_BINARY,
        SQL_C_BIT = SQL_BIT,
        SQL_C_SBIGINT = (SQL_BIGINT + SQL_SIGNED_OFFSET), /* SIGNED   BIGINT   */
        SQL_C_UBIGINT = (SQL_BIGINT + SQL_UNSIGNED_OFFSET), /* UNSIGNED BIGINT   */
        SQL_C_TINYINT = SQL_TINYINT,
        SQL_C_SLONG = (SQL_C_LONG + SQL_SIGNED_OFFSET), /* SIGNED INTEGER    */
        SQL_C_SSHORT = (SQL_C_SHORT + SQL_SIGNED_OFFSET), /* SIGNED SMALLINT   */
        SQL_C_STINYINT = (SQL_TINYINT + SQL_SIGNED_OFFSET), /* SIGNED TINYINT    */
        SQL_C_ULONG = (SQL_C_LONG + SQL_UNSIGNED_OFFSET), /* UNSIGNED INTEGER  */
        SQL_C_USHORT = (SQL_C_SHORT + SQL_UNSIGNED_OFFSET), /* UNSIGNED SMALLINT */
        SQL_C_UTINYINT = (SQL_TINYINT + SQL_UNSIGNED_OFFSET), /* UNSIGNED TINYINT  */
        SQL_C_BOOKMARK = SQL_C_ULONG, /* BOOKMARK          */
        SQL_C_VARBOOKMARK = SQL_C_BINARY,

        // ODBCVER >= 0x0350
        SQL_C_GUID = SQL_GUID /* GUID              */
    }

    template TypeToCIdentifier(T)
    {

        static if (is(T == byte))
            alias TypeToCIdentifier = SQL_C_STINYINT;
        else static if (is(T == ubyte))
            alias TypeToCIdentifier = SQL_C_UTINYINT;
        else static if (is(T == short))
            alias TypeToCIdentifier = SQL_C_SSHORT;
        else static if (is(T == ushort))
            alias TypeToCIdentifier = SQL_C_USHORT;
        else static if (is(T == int))
            alias TypeToCIdentifier = SQL_C_SLONG;
        else static if (is(T == uint))
            alias TypeToCIdentifier = SQL_C_ULONG;
        else static if (is(T == long))
            alias TypeToCIdentifier = SQL_C_SBIGINT;
        else static if (is(T == ulong))
            alias TypeToCIdentifier = SQL_C_UBIGINT;
        else static if (is(T == float))
            alias TypeToCIdentifier = SQL_C_FLOAT;
        else static if (is(T == double))
            alias TypeToCIdentifier = SQL_C_DOUBLE;
        else static if (is(T == bool))
            alias TypeToCIdentifier = SQL_C_BIT;
        else static if (is(T == char[]))
            alias TypeToCIdentifier = SQL_C_CHAR;
        else static if (is(T == wchar[]))
            alias TypeToCIdentifier = SQL_C_WCHAR;
        else static if (is(T == byte[]))
            alias TypeToCIdentifier = SQL_C_BINARY;
        else static if (is(T == SQL_DATE_STRUCT))
            alias TypeToCIdentifier = SQL_C_TYPE_DATE;
        else static if (is(T == SQL_TIME_STRUCT))
            alias TypeToCIdentifier = SQL_C_TYPE_TIME;
        else static if (is(T == SQL_TIMESTAMP_STRUCT))
            alias TypeToCIdentifier = SQL_C_TYPE_TIMESTAMP;
        else static if (is(T == SQL_NUMERIC_STRUCT))
            alias TypeToCIdentifier = SQL_C_NUMERIC;
        else static if (is(T == SQLGUID))
            alias TypeToCIdentifier = SQL_C_GUID;
        else static if (true)
            alias TypeToCIdentifier = void;

    }

    short ctypeToSQLType(short ctype)
    {
        // dfmt off
        const short[short] mymap = [
            SQL_C_STINYINT: SQL_TINYINT,
            SQL_C_UTINYINT: SQL_TINYINT,
            SQL_C_SSHORT: SQL_SMALLINT,
            SQL_C_USHORT: SQL_SMALLINT,
            SQL_C_SLONG: SQL_INTEGER,
            SQL_C_ULONG: SQL_INTEGER,
            SQL_C_SBIGINT: SQL_BIGINT,
            SQL_C_UBIGINT: SQL_BIGINT,
            SQL_C_FLOAT: SQL_REAL,
            SQL_C_DOUBLE: SQL_DOUBLE,
            SQL_C_BIT: SQL_BIT,
            SQL_C_CHAR: SQL_VARCHAR,
            SQL_C_WCHAR: SQL_WVARCHAR,
            SQL_C_BINARY: SQL_BINARY,
            SQL_C_TYPE_DATE: SQL_TYPE_DATE,
            SQL_C_TYPE_TIME: SQL_TYPE_TIME,
            SQL_C_TYPE_TIMESTAMP: SQL_TYPE_TIMESTAMP,
        ];
        // dfmt on
        return mymap[ctype];
    }

    short sqlTypeToCType(short sqltype)
    {
        // dfmt off
        const short[short] mymap = [
            SQL_TINYINT: SQL_C_STINYINT,
            SQL_SMALLINT: SQL_C_SSHORT,
            SQL_INTEGER: SQL_C_SLONG,
            SQL_BIGINT: SQL_C_SBIGINT,
            SQL_REAL: SQL_C_FLOAT,
            SQL_DOUBLE: SQL_C_DOUBLE,
            SQL_BIT: SQL_C_BIT,
            SQL_VARCHAR: SQL_C_CHAR,
            SQL_WVARCHAR: SQL_C_WCHAR,
            SQL_BINARY: SQL_C_BINARY,
            SQL_TYPE_DATE: SQL_C_TYPE_DATE,
            SQL_TYPE_TIME: SQL_C_TYPE_TIME,
            SQL_TYPE_TIMESTAMP: SQL_C_TYPE_TIMESTAMP,
        ];
        // dfmt on
        return mymap[sqltype];
    }

    /++
    Parses a value read as text (DECIMAL, NUMERIC) for a numeric getter. Integer targets
    accept a fractional part of zeros ("12.00"); `bool` accepts 1/0/true/false.

    Throws: `ConvException` if the text does not fit `T`.
    +/
    T parseText(T)(string s)
    {
        import std.algorithm.searching : all;
        import std.string : indexOf, strip;
        import std.traits : isFloatingPoint;

        s = s.strip;
        static if (is(T == bool))
        {
            if (s == "1" || s == "true")
                return true;
            if (s == "0" || s == "false")
                return false;
            throw new ConvException("not a boolean: " ~ s);
        }
        else static if (isFloatingPoint!T)
            return to!T(s);
        else
        {
            const dot = s.indexOf('.');
            if (dot >= 0)
            {
                if (!s[dot + 1 .. $].all!(c => c == '0'))
                    throw new ConvException("not a whole number: " ~ s);
                s = s[0 .. dot];
            }
            if (s.length == 0 || s == "-")
                s ~= "0"; // ".00" and "-.00"
            return to!T(s);
        }
    }

    unittest
    {
        import std.exception : assertThrown;

        assert(parseText!double("-.5") == -0.5 && parseText!long(" 12.00 ") == 12 && parseText!int(".00") == 0);
        assert(parseText!ulong("18446744073709551615") == ulong.max && parseText!bool("1"));
        assertThrown!ConvException(parseText!long("1.5"));
        assertThrown!ConvException(parseText!ubyte("300"));
    }

    SqlType fromODBCType(int t)
    {
        switch (t)
        {
        case SQL_TINYINT:
            return SqlType.TINYINT;
        case SQL_SMALLINT:
            return SqlType.SMALLINT;
        case SQL_INTEGER:
            return SqlType.INTEGER;
        case SQL_REAL:
            return SqlType.FLOAT;
        case SQL_DOUBLE:
            return SqlType.DOUBLE;
        
        case SQL_DECIMAL:
        case SQL_NUMERIC:
            return SqlType.DECIMAL;
        
        case SQL_TYPE_TIMESTAMP:
            return SqlType.DATETIME;

        case SQL_BIGINT:
            return SqlType.BIGINT;

        case SQL_TYPE_DATE:
            return SqlType.DATE;
        case SQL_TYPE_TIME:
            return SqlType.TIME;

        case SQL_CHAR:
        case SQL_WCHAR:
            return SqlType.CHAR;

        case SQL_LONGVARCHAR:
        case SQL_WLONGVARCHAR:
        case SQL_WVARCHAR:
        case SQL_VARCHAR:
            return SqlType.VARCHAR;
        case SQL_BIT:
            return SqlType.BIT;
        case SQL_BINARY:
            return SqlType.BLOB;
        default:
            return SqlType.OTHER;
        }
    }

    class ODBCConnection : ddbc.core.Connection
    {
    private:
        string url;
        string[string] params;
        string dbName;

        SQLHENV henv = SQL_NULL_HENV;
        SQLHDBC conn = SQL_NULL_HDBC;

        bool closed;
        bool autocommit = true;
        Mutex mutex;
        Mutex cancelLock; // Statement.cancel() doesn't take the lock: this keeps close() from freeing its handle (#247)

        ODBCStatement[] activeStatements;

        void closeUnclosedStatements()
        {
            // each statement frees its handle even if closing its result fails (ODBCStatement.close), and
            // a failure doesn't keep the others open: the connection frees their handles anyway
            ODBCStatement[] list = activeStatements.dup;
            foreach (stmt; list)
            {
                try
                    stmt.close();
                catch (Exception e)
                    warning("Closing a statement failed: " ~ e.msg);
            }
        }

        void checkClosed() {
            if (closed)
                throw makeSQLException("Connection is already closed", "08003", 0, SQLErrorKind.connection);
        }

    public:

        // db connections are DialectAware
        override DialectType getDialectType() {
            return DialectType.TSQL; // todo: handle TSQL and PLSQL
        }

        void lock() {
            mutex.lock();
        }

        void unlock() {
            mutex.unlock();
        }

        SQLHDBC getConnection()
        {
            return conn;
        }

        void onStatementClosed(ODBCStatement stmt)
        {
            myRemove(activeStatements, stmt);
        }

        private SQLRETURN checkenv(alias Fn, string file = __FILE__, size_t line = __LINE__)(
                Parameters!Fn args)
        {
            return check!(Fn, file, line)(henv, cast(ushort) SQL_HANDLE_ENV, args);
        }

        private SQLRETURN checkdbc(alias Fn, string file = __FILE__, size_t line = __LINE__)(
                Parameters!Fn args)
        {
            return check!(Fn, file, line)(conn, cast(ushort) SQL_HANDLE_DBC, args);
        }

        /+
        Server-side rollbacks (#241). A statement failing with an SQLSTATE of class 40 (transaction rollback: 40001
        deadlock victim or serialization failure, 40002, 40003) means the server rolled the transaction back. With
        auto-commit off the driver (msodbcsql) then starts a new transaction at once, so commit() would commit the
        statements after the error and report success. Until rollback(), statements and commit() throw. Errors that
        roll back without such a state aren't detected: SQL Server under XACT_ABORT, and back ends that abort the
        transaction on any error (PostgreSQL through psqlODBC, which reports 25P02 only on the next statement).
        +/
        bool transactionLost;

        private int sqlServer = -1; // isSqlServer: -1 until asked

        /// Whether the DBMS is SQL Server (its SQL_DBMS_NAME), which an insert id needs (#210). Call with the
        /// lock held.
        bool isSqlServer()
        {
            if (sqlServer < 0)
            {
                char[64] name;
                SQLSMALLINT length = 0;
                checkdbc!SQLGetInfo(conn, SQL_DBMS_NAME, name.ptr, cast(SQLSMALLINT) name.length, &length);
                // the length is that of the whole name, also when the buffer cut it
                const n = length < 0 ? 0 : length < name.length ? length : name.length - 1;
                sqlServer = name[0 .. n] == "Microsoft SQL Server";
            }
            return sqlServer == 1;
        }

        /// Called with the lock held after a statement call failed on `stmt`.
        void noteFailure(SQLHSTMT stmt)
        {
            if (!autocommit && diagStates(stmt, SQL_HANDLE_STMT).any!(st => st.startsWith("40")))
                transactionLost = true;
        }

        /// Called with the lock held before each statement and before commit.
        void checkTransaction()
        {
            if (transactionLost)
                throw makeSQLException("The server rolled back the transaction after an error (e.g. a deadlock); "
                    ~ "call rollback() to continue", "25000", 0, SQLErrorKind.other);
        }

        this(string url, string[string] params)
        {
            //writeln("ODBCConnection() creating connection");
            mutex = new Mutex();
            cancelLock = new Mutex();
            this.url = url;
            this.params = params;

            //writeln("parsing url " ~ url);
            checkUrlHost(url, UrlHostForm.odbc);
            extractParamsFromURL(url, this.params);
            //writeln(url);

            try
            {
                // Allocate environment handle
                checkenv!SQLAllocHandle(cast(ushort) SQL_HANDLE_ENV, SQL_NULL_HANDLE, &henv);

                // Set the ODBC version environment attribute
                checkenv!SQLSetEnvAttr(henv, SQL_ATTR_ODBC_VERSION, cast(SQLPOINTER*) SQL_OV_ODBC3, 0);

                // Allocate connection handle
                checkdbc!SQLAllocHandle(cast(ushort) SQL_HANDLE_DBC, henv, &conn);

                // Set login timeout to 5 seconds
                checkdbc!SQLSetConnectAttr(conn, SQL_LOGIN_TIMEOUT, cast(SQLPOINTER) 5, 0);
            }
            catch (ODBCError e)
                throw connectError(e);

            string[] connectionProps;

            auto server = url[7 .. $].split('/').join('\\');
            if (server.length)
                    this.params["server"] = server;
            void addToConnectionString(string key, string targetKey)
            {
                if (key in this.params)
                {
                    connectionProps ~= [targetKey ~ "=" ~this.params[key]];
                }
            }

            if ("database" in this.params)
                dbName = this.params["database"];

            addToConnectionString("dsn", "DSN");
            addToConnectionString("driver", "Driver");
            addToConnectionString("server", "Server");
            addToConnectionString("user", "Uid");
            addToConnectionString("username", "Uid");
            addToConnectionString("password", "Pwd");
            addToConnectionString("database", "Database");
            addToConnectionString("encrypt", "Encrypt"); // defaults to no
            addToConnectionString("trusted_connection", "Trusted_Connection");
            addToConnectionString("trust_server_certificate", "TrustServerCertificate"); // Yes|No

            // other potential params:
            // addToConnectionString("", "Provider"); // SQLNCLI10 or SQLNCLI11
            // addToConnectionString("", "Data Source");
            // addToConnectionString("", "Network Library"); // DBMSSOCN
            // addToConnectionString("", "Initial Catalog");
            // addToConnectionString("", "Integrated Security"); // true|false|SSPI
            // addToConnectionString("", "Asynchronous Processing"); // True|False
            // addToConnectionString("", "AttachDbFilename");
            // addToConnectionString("", "Failover Partner");
            // addToConnectionString("", "Column Encryption Setting"); // enabled;
            // addToConnectionString("", "Enclave Attestation Url");
            // addToConnectionString("", "MultipleActiveResultSets"); // true;
            // addToConnectionString("", "Packet Size"); // 4096; (default is 8192)
            string connectionString = connectionProps.join(';');

            // logged without the password
            info(connectionProps.map!(p => p.toLower.startsWith("pwd=") ? "Pwd=***" : p).join(';'));

            SQLCHAR[1024] outstr;
            SQLSMALLINT outstrlen;
            try
                checkdbc!SQLDriverConnect(conn, // ConnectionHandle
                        null, // WindowHandle
                        connectionString.dup.ptr, // InConnectionString
                        (connectionString.length).to!(short), // StringLength1
                        outstr.ptr, // OutConnectionString
                        outstr.length.to!(short), // BufferLength
                        &outstrlen, // StringLength2Ptr
                        cast(ushort) SQL_DRIVER_NOPROMPT // DriverCompletion
                        );
            catch (ODBCError e)
                throw connectError(e);

            closed = false;
            setAutoCommit(true);

            //writeln("MySQLConnection() connection created");
        }

        /// Couldn't connect: `SQLNonTransientConnectionException`, with the driver's SQLSTATE or 08001.
        private static SQLException connectError(ODBCError e)
        {
            return makeSQLException(e.msg, e.sqlState.length ? e.sqlState : "08001", e.nativeCode,
                    SQLErrorKind.connection, e, e.file, e.line);
        }

        /// Calls `fn` on the connection handle: a failure is an `SQLException`, classified by its SQLSTATE (#246).
        private void callDbc(alias Fn, string file = __FILE__, size_t line = __LINE__)(Parameters!Fn args)
        {
            try
                checkdbc!(Fn, file, line)(args);
            catch (ODBCError e)
                throw odbcError(e, e.msg);
        }

        /**
         * Closes the statements, rolls back an open transaction and disconnects. Closing twice does nothing,
         * as for statements and results.
         *
         * Throws: `SQLException` if disconnecting fails. The connection is closed anyway (its statements are
         * already), but its ODBC handles stay allocated, since a connected handle can't be freed, and the
         * server session may stay open until the server ends it (#212).
         */
        override void close()
        {
            lock();
            scope (exit)
                unlock();
            if (closed)
                return;
            try
            {
                // statements first: their handles are freed with the connection, and their results may
                // still be closed later (pods closes its range's result in a destructor). A statement
                // that fails to close doesn't keep the connection open (closeUnclosedStatements).
                closeUnclosedStatements();
                // its statements are gone: the connection is closed even if disconnecting fails, rather
                // than half closed, and closing it again does nothing
                closed = true;
                if (auto error = disconnect()) // the handles of a connected DBC can't be freed: they stay
                {
                    auto failed = new SQLException("Disconnecting failed, the server session may stay open: "
                            ~ error.msg);
                    failed.next = error; // the cause
                    throw failed;
                }
                SQLFreeHandle(SQL_HANDLE_DBC, conn);
                conn = null;
                SQLFreeHandle(SQL_HANDLE_ENV, henv);
                henv = null;
            }
            catch (SQLException e)
                throw e;
            catch (Exception e) // an Error propagates unchanged
            {
                throw odbcError(e, e.msg);
            }
        }

        /*
         * SQLDisconnect, checked (#212): with auto-commit off and a transaction open it fails (25000), so the
         * transaction is rolled back first, as the server would do when the session ends, and the disconnect
         * is tried again, also if the rollback failed (msodbcsql disconnects after the server ended the session,
         * checked with KILL; a failed rollback is logged then). Returns the error if the second
         * disconnect fails too, with the rollback's error if it failed, else null. SQL_SUCCESS_WITH_INFO
         * (01002) means disconnected, with an error.
         */
        private Exception disconnect()
        {
            Exception diagnostics(string fn)
            {
                Exception error;
                try
                    extractError(fn, conn, SQL_HANDLE_DBC, __FILE__, __LINE__);
                catch (Exception e)
                    error = e;
                return error;
            }

            Exception rollbackError;
            SQLRETURN ret = SQLDisconnect(conn);
            if (ret == SQL_ERROR && diagStates(conn, SQL_HANDLE_DBC).canFind("25000"))
            {
                if (!SQL_SUCCEEDED(SQLEndTran(cast(short) SQL_HANDLE_DBC, conn, cast(short) SQL_ROLLBACK)))
                    rollbackError = diagnostics("SQLEndTran");
                ret = SQLDisconnect(conn);
            }
            if (SQL_SUCCEEDED(ret))
            {
                if (rollbackError !is null)
                    warning("Rolling back before disconnecting failed: " ~ rollbackError.msg);
                return null;
            }
            auto error = diagnostics("SQLDisconnect");
            if (rollbackError !is null)
                return new Exception(error.msg ~ "\nRollback: " ~ rollbackError.msg, error.file, error.line, rollbackError);
            return error;
        }

        override void commit()
        {

            checkClosed();
            if (autocommit == false)
            {

                lock();
                scope (exit)
                    unlock();

                checkTransaction();
                callDbc!SQLEndTran(cast(short) SQL_HANDLE_DBC, conn, cast(short) SQL_COMMIT);
            }
        }

        override Statement createStatement()
        {
            checkClosed();

            lock();
            scope (exit)
                unlock();

            try
            {
                ODBCStatement stmt = new ODBCStatement(this);
                activeStatements ~= stmt;
                return stmt;
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg);
            }
        }

        PreparedStatement prepareStatement(string sql)
        {
            checkClosed();

            lock();
            scope (exit)
                unlock();

            try
            {
                ODBCPreparedStatement stmt = new ODBCPreparedStatement(this, sql);
                activeStatements ~= stmt;
                return stmt;
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg ~ " while execution of query " ~ sql);
            }
        }

        override string getCatalog()
        {
            return dbName;
        }

        /// Sets the given catalog name in order to select a subspace of this Connection object's database in which to work.
        override void setCatalog(string catalog)
        {
        }

        override bool isClosed()
        {
            return closed;
        }

        override void rollback()
        {
            checkClosed();

            lock();
            scope (exit)
                unlock();

            callDbc!SQLEndTran(cast(short) SQL_HANDLE_DBC, conn, cast(short) SQL_ROLLBACK);
            transactionLost = false;
        }

        override bool getAutoCommit()
        {
            return autocommit;
        }

        override void setAutoCommit(bool autoCommit)
        {
            checkClosed();
            if (this.autocommit != autoCommit)
            {
                lock();
                scope (exit)
                    unlock();

                uint ac = autoCommit ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF;

                if (autoCommit)
                    checkTransaction(); // switching auto-commit on commits
                callDbc!SQLSetConnectAttr(conn, SQL_ATTR_AUTOCOMMIT, cast(SQLPOINTER) ac, 0);
                this.autocommit = autoCommit;
                transactionLost = false;
            }
        }

        override TransactionIsolation getTransactionIsolation() {
            checkClosed();
            lock();
            scope(exit) unlock;
            // See https://odbc.dpldocs.info/v1.0.0/source/odbc.sql.d.html#L571
            long level;
            callDbc!SQLGetConnectAttr(conn, SQL_ATTR_TXN_ISOLATION, &level, 0, null);
            switch (level) {
                case SQL_TXN_READ_UNCOMMITTED:
                    return TransactionIsolation.READ_UNCOMMITTED;
                case SQL_TXN_READ_COMMITTED:
                    return TransactionIsolation.READ_COMMITTED;
                case SQL_TXN_REPEATABLE_READ:
                    return TransactionIsolation.REPEATABLE_READ;
                case SQL_TXN_SERIALIZABLE:
                    return TransactionIsolation.SERIALIZABLE;
                default:
                    return TransactionIsolation.NONE;
            }
        }

        override void setTransactionIsolation(TransactionIsolation level) {
            checkClosed();
            lock();
            scope(exit) unlock();

            uint txnLevel;
            switch (level) {
                case TransactionIsolation.READ_UNCOMMITTED:
                    txnLevel = SQL_TXN_READ_UNCOMMITTED;
                    break;
                case TransactionIsolation.READ_COMMITTED:
                default:
                    txnLevel = SQL_TXN_READ_COMMITTED;
                    break;
                case TransactionIsolation.REPEATABLE_READ:
                    txnLevel = SQL_TXN_REPEATABLE_READ;
                    break;
                case TransactionIsolation.SERIALIZABLE:
                    txnLevel = SQL_TXN_SERIALIZABLE;
                    break;
            }
            callDbc!SQLSetConnectAttr(conn, SQL_ATTR_TXN_ISOLATION, cast(SQLPOINTER) txnLevel, 0);
        }
    }

    class ODBCStatement : Statement
    {
    private:
        ODBCConnection conn;
        SQLHSTMT stmt;
        ODBCResultSet resultSet;
        ColumnInfo[] cols;

        bool closed = false;
        int appliedTimeout; // the SQL_ATTR_QUERY_TIMEOUT set on `stmt`

        /// Sets the query timeout on the statement handle when it changed (SQL_ATTR_QUERY_TIMEOUT; #247). Call
        /// with the lock held, before an execution.
        void applyTimeout()
        {
            if (queryTimeoutSeconds == appliedTimeout)
                return;
            try
                checkstmt!SQLSetStmtAttr(stmt, SQL_ATTR_QUERY_TIMEOUT,
                        cast(SQLPOINTER) cast(size_t) queryTimeoutSeconds, SQL_IS_UINTEGER);
            catch (Exception e)
                throw odbcError(e, "Setting the query timeout failed: " ~ e.msg);
            appliedTimeout = queryTimeoutSeconds;
        }

        private SQLRETURN checkstmt(alias Fn, string file = __FILE__, size_t line = __LINE__)(
                Parameters!Fn args) {
            try
                return check!(Fn, file, line)(stmt, SQL_HANDLE_STMT, args);
            catch (Exception e) {
                conn.noteFailure(stmt); // the diagnostic records stay readable until the next call on stmt
                throw e;
            }
        }

    public:
        // statements are DialectAware
        override DialectType getDialectType() {
            return conn.getDialectType();
        }

        void checkClosed() {
            enforce!SQLException(!closed, "Statement is already closed");
        }

        void lock()
        {
            conn.lock();
        }

        void unlock()
        {
            conn.unlock();
        }

        this(ODBCConnection conn)
        {
            this.conn = conn;

            checkstmt!SQLAllocHandle(cast(short) SQL_HANDLE_STMT, this.conn.conn, &stmt);
        }

        mixin QueryTimeoutProperty;

        /// Cancels what runs on this statement's handle (`SQLCancel`, which ODBC allows from another thread; #247).
        /// The query timeout is the handle's SQL_ATTR_QUERY_TIMEOUT: what it covers is up to the ODBC driver.
        override void cancel()
        {
            if (closed)
                return;
            conn.cancelLock.lock();
            scope (exit)
                conn.cancelLock.unlock();
            auto handle = stmt;
            if (closed || handle is null)
                return;
            const rc = SQLCancel(handle);
            if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO)
                throw new SQLException("SQLCancel failed (" ~ to!string(rc) ~ ")");
        }

    public:
        ODBCConnection getConnection()
        {
            checkClosed();
            return conn;
        }

        override ddbc.core.ResultSet executeQuery(string query)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            
            trace(query);
            conn.checkTransaction();
            applyTimeout();

            try
            {
                // the 3rd arg is length of the query string or SQL_NTS if the string is null terminated
                // will return 1 of:
                // 
                // SQL_SUCCESS
                // SQL_SUCCESS_WITH_INFO
                // SQL_ERROR
                // SQL_INVALID_HANDLE
                // SQL_NEED_DATA
                // SQL_NO_DATA_FOUND
                closeResultSet(); // a statement has one result at a time, as in JDBC
                try
                    checkstmt!SQLExecDirect(stmt, cast(SQLCHAR*) toStringz(query), SQL_NTS);
                catch (Exception e)
                    finishBatch(e); // throws e, after the rest of the batch ran, as in executeUpdate (#213)
                bind();
                resultSet = new ODBCResultSet(this);
                return resultSet;
            }
            catch (Exception e)
            {
                SQLFreeStmt(stmt, SQL_CLOSE); // a cursor opened before the failure
                throw odbcError(e, e.msg ~ " - while execution of query " ~ query);
            }
        }

        override int executeUpdate(string query)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            ptrdiff_t rowsAffected = 0; // an SQLLEN

            trace(query);
            conn.checkTransaction();
            applyTimeout();

            try
            {
                closeResultSet();
                try
                {
                    checkstmt!SQLExecDirect(stmt, cast(SQLCHAR*) toStringz(query), SQL_NTS);
                    checkstmt!SQLRowCount(stmt, &rowsAffected);
                }
                catch (Exception e)
                    finishBatch(e); // throws e
                finishBatch();

                return cast(int) rowsAffected;
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg ~ " While executing query: '" ~ query ~ "'");
            }
        }

        /++
        Runs `query` and gives `SCOPE_IDENTITY()` of it as a `long` in `insertId`, or an empty Variant when it
        inserted no identity value. SQL Server only: other databases throw SQLFeatureNotSupportedException
        before anything runs. The query runs in one `sp_executesql` call with the select of the id (#210), so
        in a scope of its own: temp tables it creates are dropped and its SET options end when it returns, and
        statements that must be alone in a batch (CREATE VIEW, ...) fail. It is meant for INSERT, UPDATE,
        DELETE and MERGE.
        +/
        override int executeUpdate(string query, out Variant insertId)
        {
            import std.array : replace;

            checkClosed();
            lock();
            scope (exit)
                unlock();

            trace(query);
            conn.checkTransaction();
            checkInsertIdSupported();
            applyTimeout();

            try
            {
                closeResultSet();
                const batch = "EXEC sp_executesql N'" ~ (query ~ insertIdQuery).replace("'", "''") ~ "'";
                void execute()
                {
                    checkstmt!SQLExecDirect(stmt, cast(SQLCHAR*) toStringz(batch), SQL_NTS);
                }
                return runWithInsertId(&execute, insertId);
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg ~ " While executing query: '" ~ query ~ "'");
            }
        }

        override void close()
        {
            // closing twice does nothing, as for results: Connection.close closes its statements.
            // Checked under the lock, the connection's, which Connection.close holds.
            lock();
            scope (exit)
                unlock();
            if (closed)
                return;
            try
            {
                // the handle is freed and the statement closed even if closing the result fails
                scope (exit)
                {
                    conn.cancelLock.lock();
                    SQLFreeHandle(SQL_HANDLE_STMT, stmt); // (not while cancel() uses it)
                    stmt = null;
                    closed = true;
                    conn.cancelLock.unlock();
                    conn.onStatementClosed(this);
                }
                closeResultSet();
            }
            catch (Exception e) // an Error propagates unchanged, also through Connection.close
            {
                throw odbcError(e, e.msg);
            }
        }

        /*
         * Closes the current result set, if any. When its rows weren't read to the end, the remaining results
         * of the batch are read (finishBatch), so that the rest of the batch runs and its errors are seen
         * (#213); the first one is thrown when `report` is set (ResultSet.close), else logged: before another
         * execution and in Statement.close the result is abandoned (the native driver ignores them there too).
         */
        private void closeResultSet(bool report = false)
        {
            auto rs = resultSet;
            resultSet = null;
            if (rs !is null)
            {
                rs.onStatementClosed();
                if (!rs.afterLast)
                {
                    try
                        finishBatch();
                    catch (Exception e)
                    {
                        if (report)
                            throw e;
                        warning("A statement of the batch of an abandoned result failed: " ~ e.msg);
                    }
                    return;
                }
            }
            // close the cursor, so the statement can run another query; also one without a ResultSet
            // (executeUpdate of SQL that returns rows, an exception after executing). It does nothing when
            // no cursor is open.
            SQLFreeStmt(stmt, SQL_CLOSE);
        }

        /*
         * After executeUpdate, and at the end of a result (#213): reads the remaining results of a batch, then
         * closes the cursor. All of them are read, also after an error (SQL Server runs the rest of a batch
         * after most errors), so that an error of a later statement is reported, and no result stays pending:
         * that would keep a connection
         * without MARS busy, and with some drivers discarding results could cancel statements not yet run.
         * Then the first error is thrown: `error` (the execute call's, if it failed), else the first one of
         * a later statement, with the message of a later call failure (a lost connection) added.
         *
         * It stops early when the call itself fails (isCallFailure, in any diagnostic record), when the
         * driver doesn't implement SQLMoreResults (IM001: then there is one result only), and after
         * maxErrorsInARow errors in a row, in case a driver reports an error without moving on.
         *
         * When the execute call itself failed, the driver manager may answer SQLMoreResults with SQL_NO_DATA
         * on its own (the statement is back in its prepared or allocated state). msodbcsql runs the whole
         * batch before it returns that error, so nothing is lost there (checked); with a driver that
         * returns the error before running the rest, the later results may be lost.
         *
         * `onResult`, if given, is called for each later result that is read without an error; its failure
         * counts as an error of that result.
         */
        private void finishBatch(Exception error = null, scope void delegate() onResult = null)
        {
            enum maxErrorsInARow = 1000;
            scope (exit)
                SQLFreeStmt(stmt, SQL_CLOSE);
            // the execute call itself failed (its diagnostics are still on the handle): nothing more to read
            if (error !is null && diagStates(stmt, SQL_HANDLE_STMT).any!(st => isCallFailure(st)))
                throw error;
            int errorsInARow = 0;
            string callFailure; // after `error`
            for (;;)
            {
                const ret = SQLMoreResults(stmt);
                if (ret == SQL_SUCCESS || ret == SQL_SUCCESS_WITH_INFO)
                {
                    errorsInARow = 0;
                    if (onResult !is null)
                    {
                        // a failure reading a result doesn't stop reading the others; the first error is thrown
                        // (a later one is dropped, as for the statements' own errors)
                        try
                            onResult();
                        catch (Exception e)
                        {
                            if (error is null)
                                error = e;
                        }
                    }
                    continue;
                }
                if (ret != SQL_ERROR)
                    break; // SQL_NO_DATA: the end; SQL_INVALID_HANDLE, ...: nothing more can be read
                const states = diagStates(stmt, SQL_HANDLE_STMT);
                if (states.canFind("IM001"))
                    break;
                conn.noteFailure(stmt);
                const failed = states.any!(st => isCallFailure(st));
                if (error is null || failed)
                {
                    Exception e;
                    if (states.length == 0)
                        e = new Exception("SQLMoreResults failed without diagnostics");
                    else
                    {
                        try
                            extractError("SQLMoreResults", stmt, SQL_HANDLE_STMT, __FILE__, __LINE__);
                        catch (Exception x)
                            e = x;
                    }
                    if (error is null)
                        error = e;
                    else
                        callFailure = e.msg;
                }
                if (states.length == 0 || failed || ++errorsInARow >= maxErrorsInARow)
                    break;
            }
            if (error !is null && callFailure.length)
                throw new Exception(error.msg ~ "\nThen: " ~ callFailure, error.file, error.line, error);
            if (error !is null)
                throw error;
        }

        /*
         * Insert ids (#210) are SQL Server's SCOPE_IDENTITY(), selected in the same call as the statement:
         * in a later call, or in a plain batch that inserts nothing, it gives the id of an earlier insert.
         * A plain statement runs through sp_executesql, a prepared one through the driver's sp_prepexec or
         * sp_execute; each runs it in a scope of its own.
         */
        enum insertIdColumn = "ddbc_insert_id";
        enum insertIdQuery = "\nSELECT CAST(SCOPE_IDENTITY() AS bigint) AS " ~ insertIdColumn; // ditto

        /// Throws SQLFeatureNotSupportedException unless the DBMS is SQL Server. Call with the lock held.
        void checkInsertIdSupported()
        {
            bool supported;
            try
                supported = conn.isSqlServer();
            catch (Exception e)
                throw odbcError(e, "Reading the DBMS name failed: " ~ e.msg);
            if (!supported)
                throw new SQLFeatureNotSupportedException(
                        "executeUpdate with an insert id needs SQL Server (SCOPE_IDENTITY())");
        }

        /*
         * Runs `execute`, a statement followed by insertIdQuery, and reads all of its results (finishBatch).
         * The row count is the first one the batch reports; the id is read from the result of insertIdQuery,
         * which has the single column insertIdColumn, so results of the statement itself (an OUTPUT clause)
         * are skipped. Call with the lock held.
         */
        int runWithInsertId(scope void delegate() execute, out Variant insertId)
        {
            ptrdiff_t rowsAffected = -1; // an SQLLEN
            bool counted;
            Variant id;
            void onResult()
            {
                SQLSMALLINT columns = 0;
                checkstmt!SQLNumResultCols(stmt, &columns);
                if (columns == 0)
                {
                    if (!counted)
                        checkstmt!SQLRowCount(stmt, &rowsAffected);
                    counted = true;
                    return;
                }
                if (columns != 1)
                    return;
                char[insertIdColumn.length + 2] name = 0;
                SQLSMALLINT nameLength, type, digits, nullable;
                // ColumnSize stays null, as in ColumnInfo
                checkstmt!SQLDescribeCol(stmt, 1, cast(SQLCHAR*) name.ptr, cast(SQLSMALLINT) name.length,
                        &nameLength, &type, null, &digits, &nullable);
                if (fromStringz(name.ptr) != insertIdColumn)
                    return;
                if (checkstmt!SQLFetch(stmt) == SQL_NO_DATA)
                    return;
                long value;
                ptrdiff_t indicator;
                checkstmt!SQLGetData(stmt, 1, SQL_C_SBIGINT, &value, value.sizeof, &indicator);
                id = indicator == SQL_NULL_DATA ? Variant() : Variant(value);
            }

            try
            {
                execute();
                onResult();
            }
            catch (Exception e)
                finishBatch(e); // throws e
            finishBatch(null, &onResult);
            insertId = id;
            return cast(int) rowsAffected;
        }

    private:

        void bind()
        {

            SQLSMALLINT num = 0;
            checkstmt!SQLNumResultCols(stmt, &num);

            cols.length = num;

            foreach (i; 0 .. num)
            {
                cols[i] = new ColumnInfo(i + 1);
                //check(SQLBindCol(stmt, cast(ushort)(i + 1), sqlTypeToCType(cols[i].dataType), null, 0, null), stmt, SQL_HANDLE_STMT);
            }
        }

        int getColumnCount()
        {
            return cast(int) cols.length;
        }

        ColumnInfo getColumn(int nr)
        {
            if (nr < 1 || nr > cols.length) // an SQLException, not a RangeError (#212)
                throw new SQLException("Column index " ~ to!string(nr) ~ (cols.length
                        ? " is out of range (1 to " ~ to!string(cols.length) ~ ")" : ": the result has no columns"));
            return cols[nr - 1];
        }

        /// Reads the next row of the result; false at its end, where the caller reads the rest of the batch
        /// (finishBatch, #213).
        bool fetch()
        {
            if (checkstmt!SQLFetch(stmt) == SQL_NO_DATA)
                return false;
            this.cols.each!(c => c.read());
            return true;
        }

        class ColumnInfo
        {
            ushort nr;
            string name;
            short dataType;
            short nullAble;

            Variant value;
            /// The fractional seconds of a timestamp `value` (a `DateTime`), for `getSysTime`.
            Duration fracSecs;
            /// The column's scale: the fraction digits of a timestamp, for `getString` (#208).
            short decimalDigits;

            this(int nr)
            {

                this.nr = cast(short) nr;

                short nameLen = 1000;
                char[1000] nameBuff;

                // BUG: SQLDescribeCol does not return the length of the of the column-name!
                /*checkstmt!SQLDescribeCol(stmt, this.nr, null,
                        0, &nameLen, &this.dataType, null, null, &this.nullAble);
                nameLen += 1;
                nameBuff.length = nameLen;*/

                // ColumnSize stays null: the binding declares it SQLUINTEGER*, ODBC 3 SQLULEN* (8 bytes on
                // 64-bit), so a pointer to a uint there would be overrun
                checkstmt!SQLDescribeCol(stmt, this.nr, nameBuff.ptr,
                        nameLen, null, &this.dataType, null, &this.decimalDigits, &this.nullAble);

                this.name = fromStringz(nameBuff.ptr).idup;
            }

            void read()
            {
                value = readValueAsVariant();
            }

            bool isNull()
            {
                return !value.hasValue(); //testNull == SQL_NULL_DATA;
            }

            Variant readValue(T)()
                    if (!isArray!(T) && !is(TypeToCIdentifier!(T) == void))
            {
                T val;

                // An SQLLEN (pointer-sized), as in our SQLGetData declaration:
                // a 64-bit driver writes 8 bytes here
                ptrdiff_t nullCheck = 0;

                checkstmt!SQLGetData(stmt, this.nr, TypeToCIdentifier!(T), &val, 0, &nullCheck);

                if (nullCheck == SQL_NULL_DATA)
                    return Variant();

                return Variant(val);
            }

            // Character and binary data, read in parts: a first part into a buffer on the stack, then
            // the rest. Lengths are in bytes, and character data is zero-terminated in each part.
            // (Probing the length with an empty buffer first is unreliable: SQL Server rejects it for
            // numeric data, and the Windows driver manager may write into the "empty" buffer, #115.)
            Variant readValue(T)()
                    if (isArray!(T) && !is(TypeToCIdentifier!(T) == void))
            {
                alias E = typeof(T.init[0]);
                enum size_t terminator = is(T == char[]) || is(T == wchar[]) ? 1 : 0;

                E[256] first;
                E[] buf = first[];
                T data;
                while (true)
                {
                    ptrdiff_t len = 0; // an SQLLEN (pointer-sized), see above
                    if (checkstmt!SQLGetData(stmt, this.nr, TypeToCIdentifier!(T), buf.ptr,
                            cast(ptrdiff_t)(buf.length * E.sizeof), &len) == SQL_NO_DATA)
                        break; // all parts read
                    if (len == SQL_NULL_DATA)
                        return Variant();

                    const size_t capacity = buf.length - terminator;
                    if (len != cast(int) SQL_NO_TOTAL && len / E.sizeof <= capacity)
                    {
                        data ~= buf[0 .. len / E.sizeof]; // the last part
                        break;
                    }
                    data ~= buf[0 .. capacity];
                    // len is what remained before this part, when the driver knows it
                    const size_t rest = len == cast(int) SQL_NO_TOTAL ? buf.length * 2 : len / E.sizeof - capacity;
                    buf = new E[rest + terminator];
                }

                // an empty value is a non-null empty array or string, so that binding it again doesn't store a
                // NULL (#239): `data` stays null when the driver gives no bytes (unixODBC 2.3.14)
                static if (is(T == char[]))
                    return Variant(emptyNotNull(data.idup));
                else static if (is(T == wchar[]))
                    return Variant(emptyNotNull(to!string(data))); // NCHAR/NVARCHAR as UTF-8 string
                else
                    return Variant(emptyNotNull(data));
            }

            // DATETIMEOFFSET: a SysTime in a time zone with the value's offset
            Variant readDateTimeOffset()
            {
                auto text = readValue!(char[]);
                if (!text.hasValue)
                    return text;
                // a format we don't know (another driver) stays text, so the row can still be read
                try
                    return Variant(parseDateTimeOffset(text.get!string));
                catch (Exception e)
                    return text;
            }

            Variant readValue(T)() if (is(T == DateTime))
            {
                auto val = readValue!(SQL_TIMESTAMP_STRUCT);

                if (val.type == typeid(SQL_TIMESTAMP_STRUCT))
                {
                    import core.time : nsecs;
                    auto s = val.get!(SQL_TIMESTAMP_STRUCT);
                    // nanoseconds: a driver giving a second or more would make a wrong time (#208)
                    enforce!SQLException(s.fraction < 1_000_000_000,
                            "Invalid timestamp from the driver: a fraction of " ~ to!string(s.fraction) ~ " ns");
                    fracSecs = nsecs(s.fraction);
                    return Variant(DateTime(s.year, s.month, s.day, s.hour, s.minute, s.second));
                }
                return Variant();
            }

            Variant readValue(T)() if (is(T == Date))
            {
                auto val = readValue!(SQL_DATE_STRUCT);

                if (val.type == typeid(SQL_DATE_STRUCT))
                {
                    auto s = val.get!(SQL_DATE_STRUCT);
                    return Variant(Date(s.year, s.month, s.day));
                }
                return Variant();
            }

            Variant readValue(T)() if (is(T == TimeOfDay))
            {
                auto val = readValue!(SQL_TIME_STRUCT);

                if (val.type == typeid(SQL_TIME_STRUCT))
                {
                    auto s = val.get!(SQL_TIME_STRUCT);
                    return Variant(TimeOfDay(s.hour, s.minute, s.second));
                }
                return Variant();
            }

            Variant readValueAsVariant()
            {
                // dfmt off
                switch (this.dataType)
                {
                case SQL_TINYINT: return readValue!(byte);
                case SQL_SMALLINT: return readValue!(short);
                case SQL_INTEGER: return readValue!(int);
                case SQL_BIGINT: return readValue!(long);

                case SQL_REAL: return readValue!(float);
                case SQL_FLOAT: return readValue!(double);
                case SQL_DOUBLE: return readValue!(double);

                case SQL_CHAR: return readValue!(char[]);
                case SQL_VARCHAR: return readValue!(char[]);
                case SQL_LONGVARCHAR: return readValue!(char[]);
                case SQL_WCHAR: return readValue!(wchar[]);
                case SQL_WVARCHAR: return readValue!(wchar[]);
                case SQL_WLONGVARCHAR: return readValue!(wchar[]);
                case SQL_BINARY: return readValue!(byte[]);
                case SQL_VARBINARY: return readValue!(byte[]);
                case SQL_LONGVARBINARY: return readValue!(byte[]);
                
                case SQL_NUMERIC: return readValue!(char[]); // as text, which keeps the full precision
                case SQL_DECIMAL: return readValue!(char[]);
                case SQL_BIT: return readValue!(bool);
                case SQL_TYPE_DATE: return readValue!(Date);
                case SQL_TYPE_TIME: return readValue!(TimeOfDay);
                case SQL_TYPE_TIMESTAMP: return readValue!(DateTime);
                case SQL_SS_TIMESTAMPOFFSET: return readDateTimeOffset();
                case SQL_GUID: return readValue!(char[]); // the driver formats it as a UUID string

                default:
                    // xml, sql_variant and other types the driver can convert to text
                    return readValue!(char[]);
                }
                // dfmt on
            }
        }
    }

    class ODBCPreparedStatement : ODBCStatement, PreparedStatement
    {
        string query;
        int paramCount;
        ResultSetMetaData metadata;
        ParameterMetaData paramMetadata;

        Parameter[] params;

        /// What `stmt` holds: `query`, or `query` with insertIdQuery (executeUpdate with an insert id, #210);
        /// none after a failed SQLPrepare.
        enum Prepared { none, query, withInsertId }
        Prepared prepared = Prepared.query;

        /// Prepares `query`, or `query` with insertIdQuery, unless `stmt` holds it. The bound parameters stay:
        /// they belong to the handle. Call with the lock held.
        void prepareAs(Prepared what)
        {
            if (prepared == what)
                return;
            prepared = Prepared.none;
            checkstmt!SQLPrepare(stmt, cast(SQLCHAR*) toStringz(what == Prepared.withInsertId
                    ? query ~ insertIdQuery : query), SQL_NTS);
            prepared = what;
        }

        this(ODBCConnection conn, string query)
        {
            super(conn);
            // the connection only knows statements that were created: free the handle if preparing fails (#212)
            scope (failure)
            {
                SQLFreeHandle(SQL_HANDLE_STMT, stmt);
                stmt = null;
                closed = true;
            }
            this.query = query;
            try
            {
                checkstmt!SQLPrepare(stmt, cast(SQLCHAR*) toStringz(query), SQL_NTS);
                SQLSMALLINT v = 0;
                checkstmt!SQLNumParams(stmt, &v);
                paramCount = v;
                params.length = v;
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg);
            }
        }

        void checkIndex(int index)
        {
            if (index < 1 || index > paramCount)
                throw new SQLException("Parameter index " ~ to!string(index) ~ " is out of range");
        }

    public:

        // prepared statements are DialectAware
        override DialectType getDialectType() {
            return conn.getDialectType();
        }

        /// Retrieves a ResultSetMetaData object that contains information about the columns of the ResultSet object that will be returned when this PreparedStatement object is executed.
        override ResultSetMetaData getMetaData()
        {
            return metadata;
        }

        /// Retrieves the number, types and properties of this PreparedStatement object's parameters.
        override ParameterMetaData getParameterMetaData()
        {
            throw new SQLException("Method not implemented");
        }

        override int executeUpdate()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            
            trace(stmt);
            conn.checkTransaction();
            applyTimeout();

            try
            {
                closeResultSet();
                prepareAs(Prepared.query);
                ptrdiff_t rowsAffected = 0; // an SQLLEN
                try
                {
                    checkstmt!SQLExecute(stmt);
                    checkstmt!SQLRowCount(stmt, &rowsAffected);
                }
                catch (Exception e)
                    finishBatch(e); // throws e
                finishBatch();
                return cast(int) rowsAffected;
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg);
            }
        }

        /++
        Executes the statement and gives `SCOPE_IDENTITY()` of it as a `long` in `insertId`, or an empty
        Variant when it inserted no identity value. SQL Server only: other databases throw
        SQLFeatureNotSupportedException before anything runs. The statement is prepared again with the
        select of the id appended (#210), and back without it by the next `executeUpdate()` or
        `executeQuery()`: switching between them costs a prepare on the server each time.
        +/
        override int executeUpdate(out Variant insertId)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            
            trace(stmt);
            conn.checkTransaction();
            checkInsertIdSupported();
            applyTimeout();

            try
            {
                closeResultSet();
                prepareAs(Prepared.withInsertId);
                void execute()
                {
                    checkstmt!SQLExecute(stmt);
                }
                return runWithInsertId(&execute, insertId);
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg);
            }
        }

        override ddbc.core.ResultSet executeQuery()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            trace(stmt);
            conn.checkTransaction();
            applyTimeout();

            try
            {
                closeResultSet();
                prepareAs(Prepared.query);
                try
                    checkstmt!SQLExecute(stmt);
                catch (Exception e)
                    finishBatch(e); // throws e, after the rest of the batch ran, as in executeUpdate (#213)
                bind();
                resultSet = new ODBCResultSet(this);
                return resultSet;
            }
            catch (Exception e)
            {
                SQLFreeStmt(stmt, SQL_CLOSE); // a cursor opened before the failure
                throw odbcError(e, e.msg);
            }
        }

        override void clearParameters()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            try
            {
                for (int i = 1; i <= paramCount; i++)
                    setNull(i);
            }
            catch (Exception e)
            {
                throw odbcError(e, e.msg);
            }
        }

        struct Parameter
        {
            SQLSMALLINT bindType;
            SQLSMALLINT dbtype;

            void[] data;
            /// Length/indicator for SQLBindParameter: SQL_NULL_DATA for a NULL. It must stay
            /// valid until the statement is executed; `params` is not reallocated after prepare.
            /// An SQLLEN (pointer-sized), as in our SQLBindParameter declaration.
            ptrdiff_t indicator;
        }

        void bindParam(T)(int parameterIndex, T x)
        {

            checkClosed();
            lock();
            scope (exit)
                unlock();
            checkIndex(parameterIndex);

            auto param = &params[parameterIndex - 1];

            // ColumnSize: the length of character and binary data, at least 1, since some drivers, such
            // as Microsoft Access's, reject 0. Above 8000 it is 0: SQL Server's driver rejects larger
            // sizes, and binds 0 as varchar(max)/varbinary(max) (SQL_LONGVARCHAR would give the legacy
            // text type, which LEN() and comparisons reject). Other types don't use it.
            size_t columnSize = 0;
            // DecimalDigits: the fractional digits of a timestamp
            short decimalDigits = 0;
            static if (isArray!(T)) {
                if (x.length <= 8000)
                    columnSize = x.length == 0 ? 1 : x.length;
                // the length goes in the indicator, so an embedded zero doesn't end the value
                param.indicator = cast(ptrdiff_t) x.length;
            }
            // Temporal types: ColumnSize is the length of the value as text, DecimalDigits the fractional
            // digits of a timestamp. SQL Server refuses a fraction with more digits than DecimalDigits
            // (22008), so a timestamp with a fraction gets 7 digits, SysTime's resolution (100 ns); the
            // server converts it to the column's precision. Without a fraction it is 19 and 0 digits,
            // which drivers without fractional seconds (Access) accept.
            static if (is(T == SQL_TIMESTAMP_STRUCT)) {
                if (x.fraction != 0) {
                    columnSize = 27;
                    decimalDigits = 7;
                } else
                    columnSize = 19;
            } else static if (is(T == SQL_DATE_STRUCT))
                columnSize = 10;
            else static if (is(T == SQL_TIME_STRUCT))
                columnSize = 8;
            static if (is(T == char[]))
                param.data = cast(void[]) (x ~ '\0');
            else static if (isArray!(T))
                param.data = x.length == 0 ? cast(void[]) emptyParameterData[0 .. 0] : cast(void[]) x;
            else
                param.data = cast(void[])[x];
            param.bindType = TypeToCIdentifier!(T);
            // binary data as the variable-length type: SQL_BINARY is fixed-length
            param.dbtype = param.bindType == SQL_C_BINARY ? SQL_VARBINARY : ctypeToSQLType(TypeToCIdentifier!(T));
            static if (!isArray!(T))
                param.indicator = cast(ptrdiff_t) param.data.length; // the driver knows the size from the C type

            try
                checkstmt!SQLBindParameter(stmt, cast(ushort) parameterIndex, SQL_PARAM_INPUT,
                        param.bindType, param.dbtype, columnSize, decimalDigits, param.data.ptr,
                        cast(ptrdiff_t) param.data.length, &param.indicator);
            catch (Exception e)
                throw odbcError(e, e.msg);
        }

        override void setFloat(int parameterIndex, float x)
        {
            bindParam(parameterIndex, x);
        }

        override void setDouble(int parameterIndex, double x)
        {
            bindParam(parameterIndex, x);
        }

        override void setBoolean(int parameterIndex, bool x)
        {
            bindParam(parameterIndex, x);
        }

        override void setLong(int parameterIndex, long x)
        {
            bindParam(parameterIndex, x);
        }

        override void setUlong(int parameterIndex, ulong x)
        {
            bindParam(parameterIndex, x);
        }

        override void setInt(int parameterIndex, int x)
        {
            bindParam(parameterIndex, x);
        }

        override void setUint(int parameterIndex, uint x)
        {
            bindParam(parameterIndex, x);
        }

        override void setShort(int parameterIndex, short x)
        {
            bindParam(parameterIndex, x);
        }

        override void setUshort(int parameterIndex, ushort x)
        {
            bindParam(parameterIndex, x);
        }

        override void setByte(int parameterIndex, byte x)
        {
            bindParam(parameterIndex, x);
        }

        override void setUbyte(int parameterIndex, ubyte x)
        {
            bindParam(parameterIndex, x);
        }

        /// A `null` array is bound as NULL, an empty one as an empty value (#239).
        override void setBytes(int parameterIndex, byte[] x)
        {
            if (x is null)
                setNull(parameterIndex, SqlType.VARBINARY);
            else
                bindParam(parameterIndex, x);
        }

        /// ditto
        override void setUbytes(int parameterIndex, ubyte[] x)
        {
            if (x is null)
                setNull(parameterIndex, SqlType.VARBINARY);
            else
                bindParam(parameterIndex, cast(byte[]) cast(void[]) x);
        }

        /// Sent as text (`Decimal.toFixedString`); the server converts it to the column type.
        override void setDecimal(int parameterIndex, Decimal x)
        {
            setString(parameterIndex, x.toFixedString());
        }

        override void setString(int parameterIndex, string x)
        {
            bindParam(parameterIndex, x.dup);
        }

        /++
        Sent as a timestamp in UTC, as the native SQL Server driver does; `getSysTime` reads timestamps
        as UTC. (Before ddbc 0.14.4 the date and time in `x`'s own time zone were sent.) A value with
        fractional seconds is sent with 7 digits (100 ns), as `datetime2(7)` on SQL Server, and the
        server converts it to the column's type. Note that SQL Server compares a legacy `datetime`
        column (1/300 s steps) with such a value exactly, so `12:34:56.123` read from a `datetime`
        column doesn't equal the stored `12:34:56.1233333...` in a `WHERE`.
        +/
        override void setSysTime(int parameterIndex, SysTime x) {
            const utc = x.toUTC();
            // `fraction` is in nanoseconds
            bindParam(parameterIndex, SQL_TIMESTAMP_STRUCT(utc.year, utc.month, utc.day, utc.hour,
                    utc.minute, utc.second, cast(uint)(utc.fracSecs.total!"hnsecs" * 100)));
        }

        override void setDateTime(int parameterIndex, DateTime x)
        {
            bindParam(parameterIndex, SQL_TIMESTAMP_STRUCT(x.year, x.month,
                    x.day, x.hour, x.minute, x.second, 0));
        }

        override void setDate(int parameterIndex, Date x)
        {
            bindParam(parameterIndex, SQL_DATE_STRUCT(x.year, x.month, x.day));
        }

        override void setTime(int parameterIndex, TimeOfDay x)
        {
            bindParam(parameterIndex, SQL_TIME_STRUCT(x.hour, x.minute, x.second));
        }

        override void setVariant(int parameterIndex, Variant x)
        {
            unqualify(x); // a const or immutable value (#238, #289)
            if (isNullVariant(x)) { // both forms of NULL: empty, as getVariant gives it, and Variant(null) (#229)
                setNull(parameterIndex);
                return;
            }
            if (auto d = x.peek!Decimal)
            {
                setDecimal(parameterIndex, *d);
                return;
            }
            if (x.type == typeid(float))
                setFloat(parameterIndex, x.get!(float));
            else if (x.type == typeid(double))
                setDouble(parameterIndex, x.get!(double));
            else if (x.type == typeid(bool))
                setBoolean(parameterIndex, x.get!(bool));
            else if (x.type == typeid(long))
                setLong(parameterIndex, x.get!(long));
            else if (x.type == typeid(ulong))
                setUlong(parameterIndex, x.get!(ulong));
            else if (x.type == typeid(int))
                setInt(parameterIndex, x.get!(int));
            else if (x.type == typeid(uint))
                setUint(parameterIndex, x.get!(uint));
            else if (x.type == typeid(short))
                setShort(parameterIndex, x.get!(short));
            else if (x.type == typeid(ushort))
                setUshort(parameterIndex, x.get!(ushort));
            else if (x.type == typeid(byte))
                setByte(parameterIndex, x.get!(byte));
            else if (x.type == typeid(ubyte))
                setUbyte(parameterIndex, x.get!(ubyte));
            else if (x.type == typeid(byte[]))
                setBytes(parameterIndex, x.get!(byte[]));
            else if (x.type == typeid(ubyte[]))
                setUbytes(parameterIndex, x.get!(ubyte[]));
            else if (x.type == typeid(string))
                setString(parameterIndex, x.get!(string));
            else if (x.type == typeid(DateTime))
                setDateTime(parameterIndex, x.get!(DateTime));
            else if (x.type == typeid(SysTime))
                setSysTime(parameterIndex, x.get!(SysTime));
            else if (x.type == typeid(Date))
                setDate(parameterIndex, x.get!(Date));
            else if (x.type == typeid(TimeOfDay))
                setTime(parameterIndex, x.get!(TimeOfDay));
            else
                throw new SQLException("Type inside variant is not supported!");

        }

        override void setNull(int parameterIndex)
        {
            setNull(parameterIndex, SqlType.VARCHAR);
        }

        /// Binds a NULL: as a VARBINARY for the binary types (`VARBINARY`, `LONGVARBINARY`,
        /// `BLOB`), since SQL Server doesn't convert a varchar to varbinary(max) implicitly,
        /// not even a NULL (#239); as a VARCHAR for the others, which the server converts
        /// to the column type.
        override void setNull(int parameterIndex, int sqlType)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            checkIndex(parameterIndex);

            auto param = &params[parameterIndex - 1];
            param.data = null;
            const binary = sqlType == SqlType.VARBINARY || sqlType == SqlType.LONGVARBINARY || sqlType == SqlType.BLOB;
            param.bindType = binary ? SQL_C_BINARY : SQL_C_CHAR;
            param.dbtype = binary ? SQL_VARBINARY : SQL_VARCHAR;
            param.indicator = SQL_NULL_DATA;
            try
                checkstmt!SQLBindParameter(stmt, cast(ushort) parameterIndex, SQL_PARAM_INPUT, param.bindType,
                        param.dbtype, 1, 0, null, 0, &param.indicator);
            catch (Exception e)
                throw odbcError(e, e.msg);
        }

        override string toString() {
            return this.query;
        }
    }

    class ODBCResultSet : ResultSetImpl
    {
    private:
        ODBCStatement stmt;
        ResultSetMetaData metadata;
        bool closed;
        int currentRowIndex;
        int[string] columnMap;
        bool lastIsNull;

        bool _hasRows;
        bool _isLastRow;
        bool afterLast; // next() reached the end: the rest of the batch was read, the cursor closed (finishBatch)

        ODBCStatement.ColumnInfo[string] colsByName;

        void checkClosed()
        {
            if (closed)
                throw new SQLException("Result set is already closed");
        }

    public:

        void lock()
        {
            stmt.lock();
        }

        void unlock()
        {
            stmt.unlock();
        }

        this(ODBCStatement stmt)
        {
            this.stmt = stmt;

            _hasRows = true; //stmt.fetch();
            _isLastRow = false;

            ColumnMetadataItem[] items;
            items.length = stmt.cols.length;
   
            foreach (i, col; stmt.cols)
            {
                colsByName[col.name] = col;
                items[i] = new ColumnMetadataItem();
                items[i].catalogName = stmt.conn.getCatalog();
                items[i].name = col.name;
                items[i].label = col.name;
                items[i].type = col.dataType.fromODBCType();
                items[i].typeName = (cast(SqlType) items[i].type).to!(string);
                items[i].isNullable = col.nullAble == SQL_NULLABLE;

                debug tracef("Column meta data: catalogName='%s', name='%s', typeName='%s'", items[i].catalogName, items[i].name, items[i].typeName);
            }

            metadata = new ResultSetMetaDataImpl(items);

        }

        void onStatementClosed()
        {
            closed = true;
        }

        string decodeTextBlob(ubyte[] data)
        {
            char[] res = new char[data.length];
            foreach (i, ch; data)
            {
                res[i] = cast(char) ch;
            }
            return to!string(res);
        }

        // ResultSet interface implementation

        //Retrieves the number, types and properties of this ResultSet object's columns
        override ResultSetMetaData getMetaData()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return metadata;
        }

        override void close()
        {
            // closing twice does nothing, as in JDBC: the statement closes its result when it runs
            // another query, and the caller may still close it afterwards. Checked under the lock; first
            // without it, so closing a closed result takes no lock (pods closes its range's result in a
            // destructor, which may run in a GC finalizer).
            if (closed)
                return;
            lock();
            scope (exit)
                unlock();
            if (closed)
                return;
            closed = true;
            // a safety check: an older result is already closed (closeResultSet), and must not close the
            // current one
            if (stmt.resultSet is this)
            {
                // before the end of the rows: reads the rest of the batch and throws its first error (#213)
                try
                    stmt.closeResultSet(true);
                catch (Exception e)
                    throw odbcError(e, e.msg);
            }
        }

        override bool first()
        {
            /*checkClosed();
            lock();
            scope (exit)
                unlock();
            currentRowIndex = 0;

            return check(SQLFetchScroll(stmt.stmt, SQL_FETCH_FIRST, 0), stmt.stmt, SQL_HANDLE_STMT) != SQL_NO_DATA;*/

            throw new SQLException("Method not implemented");

        }

        override bool isFirst()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return _hasRows && currentRowIndex == 0;
        }

        override bool isLast()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return _hasRows && _isLastRow;
        }

        override bool next()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            if (afterLast)
                return false;
            try
            {
                bool more;
                try
                    more = stmt.fetch();
                catch (Exception e)
                {
                    // an error in the rows ends them: the rest of the batch is read, and this error thrown
                    // (once: neither another next() nor close() reads the cursor again)
                    afterLast = true;
                    stmt.finishBatch(e); // throws e
                }
                if (!more)
                {
                    // the end of the rows: the remaining results of the batch are read, and the first error of
                    // its later statements is thrown here (#213)
                    afterLast = true;
                    stmt.finishBatch();
                    return false;
                }
            }
            catch (Exception e)
                throw odbcError(e, e.msg);

            currentRowIndex++;
            return true;
        }

        override int findColumn(string columnName)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            auto p = (columnName in colsByName);
            if (!p)
                throw new SQLException("Column " ~ columnName ~ " not found");
            return p.nr;
        }

        override bool getBoolean(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(bool)(columnIndex);
        }

        override ubyte getUbyte(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(ubyte)(columnIndex);
        }

        override byte getByte(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(byte)(columnIndex);
        }

        override short getShort(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(short)(columnIndex);
        }

        override ushort getUshort(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(ushort)(columnIndex);
        }

        override int getInt(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(int)(columnIndex);
        }

        override uint getUint(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(uint)(columnIndex);
        }

        override long getLong(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(long)(columnIndex);
        }

        override ulong getUlong(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(ulong)(columnIndex);
        }

        override double getDouble(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(double)(columnIndex);
        }

        override float getFloat(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            return valueAs!(float)(columnIndex);
        }

        private Type getArray(Type)(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            auto val = stmt.getColumn(columnIndex).value;
            lastIsNull = !val.hasValue;
            if (lastIsNull)
                return cast(Type)null;
            // binary columns are read as byte[]: getUbytes gets the same bytes (#239)
            if (auto b = val.peek!(byte[]))
                return cast(Type) *b;
            if (auto u = val.peek!(ubyte[]))
                return cast(Type) *u;
            if (!val.convertsTo!(Type))
                throw new SQLException("Cannot convert column " ~ to!string(columnIndex) ~ " (" ~ val.type.toString() ~ ") to "
                        ~ Type.stringof);
            return val.get!(Type);
        }

        override byte[] getBytes(int columnIndex)
        {
            return getArray!(byte[])(columnIndex);

            //return stmt.getColumn(columnIndex).value.get!(byte[]);
        }

        override ubyte[] getUbytes(int columnIndex)
        {
            return getArray!(ubyte[])(columnIndex);
        }

        override string getString(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            auto column = stmt.getColumn(columnIndex);
            auto v = column.value;
            lastIsNull = !v.hasValue;
            if (lastIsNull)
                return null;
            // dates and timestamps as SQL Server writes them, with the column's fraction digits, as the native
            // driver gives them (#208); Phobos' toString wrote 2026-Nov-23 and dropped the fraction
            if (auto dt = v.peek!(DateTime))
                return sqlServerTimestampText(*dt, column.fracSecs, column.decimalDigits);
            if (auto st = v.peek!(SysTime)) {
                const offset = st.utcOffset;
                return sqlServerTimestampText(cast(DateTime) *st, st.fracSecs, column.decimalDigits, &offset);
            }
            if (auto d = v.peek!(Date))
                return d.toISOExtString();
            return v.convertsTo!(string) ? v.get!(string) : v.toString();
        }

        /++
        The value of a column as `T`, for the numeric and boolean getters: converted between
        integer widths with range checks, and parsed from text (DECIMAL and NUMERIC are read as
        text). NULL gives 0 (`false`), as in the other drivers.
        +/
        private T valueAs(T)(int columnIndex)
        {
            import std.traits : isFloatingPoint;

            auto v = stmt.getColumn(columnIndex).value;
            lastIsNull = !v.hasValue;
            if (lastIsNull)
                return cast(T) 0; // not T.init, which is NaN for floating-point types
            if (v.convertsTo!(T))
                return v.get!(T);
            try
            {
                if (v.convertsTo!(string))
                    return parseText!(T)(v.get!(string));
                static if (is(T == bool))
                {
                    if (v.convertsTo!(long))
                        return v.get!(long) != 0;
                }
                else static if (isFloatingPoint!T)
                {
                    if (v.convertsTo!(double))
                        return cast(T) v.get!(double);
                }
                else
                {
                    if (v.convertsTo!(long))
                        return to!T(v.get!(long));
                    if (v.convertsTo!(ulong))
                        return to!T(v.get!(ulong));
                }
            }
            catch (ConvException)
            {
                // reported below
            }
            throw new SQLException("Cannot convert column " ~ to!string(columnIndex) ~ " to " ~ T.stringof);
        }

        /// Timestamps are read as UTC, as `setSysTime` writes them; DATETIMEOFFSET (SQL Server) values
        /// keep their offset. A date is midnight UTC.
        override SysTime getSysTime(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            auto column = stmt.getColumn(columnIndex);
            Variant v = column.value;
            lastIsNull = !v.hasValue;
            if (lastIsNull) {
                return SysTime.init; // NULL (#226)
            }

            if (v.convertsTo!(SysTime)) {
                return v.get!(SysTime);
            }
            // a timestamp column, read as DateTime: in UTC, as setSysTime writes it
            if (auto dt = v.peek!(DateTime)) {
                return SysTime(*dt, column.fracSecs, UTC());
            }
            if (auto d = v.peek!(Date)) {
                return SysTime(DateTime(*d), UTC()); // midnight
            }
            throw new SQLException("Cannot convert '" ~ v.toString() ~ "' to SysTime");
        }

        override DateTime getDateTime(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            Variant v = stmt.getColumn(columnIndex).value;
            lastIsNull = !v.hasValue;
            if (lastIsNull) {
                return DateTime.init; // NULL (#226)
            }

            if (v.convertsTo!(DateTime)) {
                return v.get!(DateTime);
            }
            // DATETIMEOFFSET, read as SysTime: its date and time at its own offset
            if (auto st = v.peek!(SysTime)) {
                return cast(DateTime) *st;
            }
            if (auto d = v.peek!(Date)) {
                return DateTime(*d); // midnight
            }
            throw new SQLException("Cannot convert '" ~ v.toString() ~ "' to DateTime");
        }

        /// The date of a date or timestamp; for DATETIMEOFFSET, the date at its own offset. A value
        /// read as text (CHAR, VARCHAR) is parsed: `yyyy-mm-dd`, then optionally a space or `T` and
        /// anything, such as a time. (`getDateTime` and `getSysTime` don't parse text.)
        /// NULL gives `Date.init`, as in the native SQL Server driver.
        override Date getDate(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            auto v = stmt.getColumn(columnIndex).value;
            lastIsNull = !v.hasValue;
            if (lastIsNull)
                return Date.init;
            if (auto d = v.peek!(Date))
                return *d;
            if (auto dt = v.peek!(DateTime))
                return dt.date;
            if (auto st = v.peek!(SysTime))
                return (cast(DateTime) *st).date;
            if (auto s = v.peek!(string)) {
                try
                    return parseDateText(*s);
                catch (Exception e) // DateTimeException; UTFException for text that isn't UTF-8
                    throw new SQLException("Cannot convert '" ~ *s ~ "' to Date");
            }
            throw new SQLException("Cannot convert column " ~ to!string(columnIndex) ~ " to Date");
        }

        /// The time of a time or timestamp column, without fractional seconds; for DATETIMEOFFSET, the
        /// time at its own offset. SQL Server's `time` is read as text and parsed. NULL gives
        /// `TimeOfDay.init`, as in the native SQL Server driver.
        override TimeOfDay getTime(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            auto v = stmt.getColumn(columnIndex).value;
            lastIsNull = !v.hasValue;
            if (lastIsNull)
                return TimeOfDay.init;
            if (auto t = v.peek!(TimeOfDay))
                return *t;
            if (auto dt = v.peek!(DateTime))
                return dt.timeOfDay;
            if (auto st = v.peek!(SysTime))
                return (cast(DateTime) *st).timeOfDay;
            if (auto s = v.peek!(string)) {
                try
                    return parseTimeText(*s);
                catch (Exception e) // DateTimeException; UTFException for text that isn't UTF-8
                    throw new SQLException("Cannot convert '" ~ *s ~ "' to TimeOfDay");
            }
            throw new SQLException("Cannot convert column " ~ to!string(columnIndex) ~ " to TimeOfDay");
        }

        override Variant getVariant(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();

            Variant v = stmt.getColumn(columnIndex).value;
            lastIsNull = !v.hasValue; // a NULL is an empty Variant (#226)
            return v;
        }

        override bool wasNull()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return lastIsNull;
        }

        override bool isNull(int columnIndex)
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return stmt.getColumn(columnIndex).isNull();
        }

        //Retrieves the Statement object that produced this ResultSet object.
        override Statement getStatement()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            return stmt;
        }

        //Retrieves the current row number
        override int getRow()
        {
            checkClosed();
            lock();
            scope (exit) unlock();

            return this.currentRowIndex;
        }

    }

    // sample URL:
    // odbc://localhost:1433/DatabaseName
    class ODBCDriver : Driver
    {
        // returns a string on the format:
        //          odbc://localhost,1433?user=sa,password=Ser3tP@ssw0rd,driver=FreeTDS
        public static string generateUrl(string host = "localhost", ushort port = 1433, string[string] params = null)
        {
            import std.array : byPair;
            import std.algorithm.iteration : joiner;
            return "odbc://" ~ host ~ "," ~ to!string(port) ~ ( (params is null)? "" : "?" ~ to!string(joiner(params.byPair.map!(p => p.key ~ "=" ~ p.value), ",")));
        }

        public static string[string] setUserAndPassword(string username, string password)
        {
            string[string] params;
            params["user"] = username;
            params["password"] = password;
            return params;
        }

        override ddbc.core.Connection connect(string url, string[string] params)
        {
            //writeln("ODBCDriver.connect " ~ url);
            return new ODBCConnection(url, params);
        }
    }

    // unittest
    // {
    //     static if (ODBC_TESTS_ENABLED)
    //     {

    //         import std.conv;

    //         DataSource ds = createUnitTestODBCDataSource();

    //         auto conn = ds.getConnection();
    //         scope (exit)
    //             conn.close();
    //         auto stmt = conn.createStatement();
    //         scope (exit)
    //             stmt.close();

    //         //assert(stmt.executeUpdate("CREATE DATABASE testdb") == -1);
    //         //assert(stmt.executeUpdate("USE testdb") == -1);

    //         assert(stmt.executeUpdate(
    //                 "IF OBJECT_ID('ddbct1', 'U') IS NOT NULL DROP TABLE ddbct1") == -1);
            
    //         // Some Databases has `not null` as default.
    //         assert(stmt.executeUpdate("CREATE TABLE ddbct1 ( " ~ "id int not null primary key, "
    //                 ~ "name varchar(250) null, " ~ "comment varchar(max) null, " ~ "ts datetime null)") == -1);
    //         assert(stmt.executeUpdate("INSERT INTO ddbct1(id, name, comment, ts) VALUES(1, 'name1dfgdfg', 'comment for line 1', '2017-02-03T12:30:25' )") == 1);
    //         assert(stmt.executeUpdate("INSERT INTO ddbct1(id, name, comment) VALUES"
    //                 ~ "(2, 'name2', 'comment for line 2 - can be very long'), "
    //                 ~ "(3, 'name3', 'this is line 3')") == 2);

    //         assert(stmt.executeUpdate("INSERT INTO ddbct1(id, name) VALUES (4, 'name4')") == 1);
    //         assert(stmt.executeUpdate("INSERT INTO ddbct1(id, comment) VALUES(5, '')") == 1);
    //         assert(stmt.executeUpdate("INSERT INTO ddbct1(id, name) VALUES(6, '')") == 1);
    //         assert(stmt.executeUpdate("UPDATE ddbct1 SET name= name + '_x' WHERE id IN (3, 4)") == 2);

    //         PreparedStatement ps = conn.prepareStatement("UPDATE ddbct1 SET name=? WHERE id=?");
    //         //ps.setString(1, null);
    //         ps.setString(1, "null");
    //         ps.setLong(2, 3);
    //         assert(ps.executeUpdate() == 1);

    //         auto rs = stmt.executeQuery("SELECT id, name name_alias, comment, ts FROM ddbct1 ORDER BY id");

    //         // testing result set meta data
    //         ResultSetMetaData meta = rs.getMetaData();
    //         assert(meta.getColumnCount() == 4);
    //         assert(meta.getColumnName(1) == "id");
    //         assert(meta.getColumnLabel(1) == "id");
    //         assert(meta.isNullable(1) == false);
    //         assert(meta.isNullable(2) == true);
    //         assert(meta.isNullable(3) == true);
    //         assert(meta.getColumnName(2) == "name_alias");
    //         assert(meta.getColumnLabel(2) == "name_alias");
    //         assert(meta.getColumnName(3) == "comment");

    //         //writeln("type: ", meta.getColumnTypeName(1));
    //         //writeln("type: ", meta.getColumnTypeName(2));
    //         //writeln("type: ", meta.getColumnTypeName(3));
    //         //writeln("type: ", meta.getColumnTypeName(4));

    //         // not supported
    //         //int rowCount = rs.getFetchSize();
    //         //assert(rowCount == 6);
    //         int index = 1;
    //         while (rs.next())
    //         {
    //             assert(!rs.isNull(1));
    //             //ubyte[] bytes = rs.getUbytes(3);
    //             //int rowIndex = rs.getRow();
    //             //writeln("row = ", rs.getRow());
    //             //assert(rowIndex == index);
                
    //             // BUG: the Type is defined as `BIGINT` but is read as double on some platforms insted of long! `INT` works with getLong()!
    //             // long id = rs.getLong(1);
    //             long id = rs.getDouble(1).to!long;

    //             //writeln("id = ", id);

    //             //writeln("field2 = '" ~ rs.getString(2) ~ "'");
    //             assert(id == index);
    //             //writeln("field2 = '" ~ rs.getString(2) ~ "'");
    //             //writeln("field3 = '" ~ rs.getString(3) ~ "'");
    //             //writeln("wasNull = " ~ to!string(rs.wasNull()));
    //             if (id == 1)
    //             {
    //                 DateTime ts = rs.getDateTime(4);
    //                 assert(ts == DateTime(2017, 02, 03, 12, 30, 25));
    //             }
    //             if (id == 4)
    //             {
    //                 assert(rs.getString(2) == "name4_x");
    //                 assert(rs.isNull(3));
    //             }
    //             if (id == 5)
    //             {
    //                 assert(rs.isNull(2));
    //                 assert(!rs.isNull(3));
    //             }
    //             if (id == 6)
    //             {
    //                 assert(!rs.isNull(2));
    //                 assert(rs.isNull(3));
    //             }
    //             //writeln(to!string(rs.getLong(1)) ~ "\t" ~ rs.getString(2) ~ "\t" ~ strNull(rs.getString(3)) ~ "\t[" ~ to!string(bytes.length) ~ "]");
    //             index++;
    //         }

    //         PreparedStatement ps2 = conn.prepareStatement(
    //                 "SELECT id, name, comment FROM ddbct1 WHERE id >= ?");
    //         scope (exit)
    //             ps2.close();
    //         ps2.setLong(1, 3);
    //         rs = ps2.executeQuery();
    //         while (rs.next())
    //         {
    //             //writeln(to!string(rs.getLong(1)) ~ "\t" ~ rs.getString(2) ~ "\t" ~ strNull(rs.getString(3)));
    //             index++;
    //         }

    //         // checking last insert ID for prepared statement
    //         PreparedStatement ps3 = conn.prepareStatement(
    //                 "INSERT INTO ddbct1 (id, name) values (7, 'New String 1')");
    //         scope (exit)
    //             ps3.close();
    //         Variant newId;
    //         // does not work!
    //         //assert(ps3.executeUpdate(newId) == 1);
    //         //writeln("Generated insert id = " ~ newId.toString());
    //         //assert(newId.get!ulong > 0);

    //         // checking last insert ID for normal statement
    //         Statement stmt4 = conn.createStatement();
    //         scope (exit)
    //             stmt4.close();
    //         Variant newId2;
    //         // does not work!
    //         //assert(stmt.executeUpdate("INSERT INTO ddbct1 (id, name) values (8, 'New String 2')", newId2) == 1);
    //         //writeln("Generated insert id = " ~ newId2.toString());
    //         //assert(newId2.get!ulong > 0);

    //     }
    // }

    shared static this() {
        // register ODBCDriver
        import ddbc.common;

        DriverFactory.registerDriverFactory("odbc", delegate() {
            return new ODBCDriver();
        });
    }

}
