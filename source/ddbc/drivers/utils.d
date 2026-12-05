/**
 * DDBC - D DataBase Connector - abstraction layer for RDBMS access, with interface similar to JDBC. 
 * 
 * Source file ddbc/drivers/mysqlddbc.d.
 *
 * DDBC library attempts to provide implementation independent interface to different databases.
 * 
 * Set of supported RDBMSs can be extended by writing Drivers for particular DBs.
 * 
 * JDBC documentation can be found here:
 * $(LINK http://docs.oracle.com/javase/1.5.0/docs/api/java/sql/package-summary.html)$(BR)
 *
 * This module contains misc utility functions which may help in implementation of DDBC drivers.
 * 
 * Copyright: Copyright 2013
 * License:   $(LINK www.boost.org/LICENSE_1_0.txt, Boost License 1.0).
 * Author:   Vadim Lopatin
 */
module ddbc.drivers.utils;

private import std.conv : ConvException;
private import std.datetime : Date, DateTime, TimeOfDay;
private import std.datetime.date;
private import std.datetime.systime : SysTime;
private import std.datetime.timezone : UTC;
private import std.format : formattedRead;
//private import std.traits : isSomeString;
private import std.algorithm : canFind;
private import ddbc.core : makeSQLException, SQLErrorKind, SQLException;
private import dbwire.exception : DbException;
private import std.variant : Variant;

/**
 * The query timeout of a driver's statement (#247): `setQueryTimeout` and `getQueryTimeout` for a class with a
 * `checkClosed()` method.
 */
mixin template QueryTimeoutProperty() {
    private int queryTimeoutSeconds;

    /// See `ddbc.core.Statement.setQueryTimeout`.
    override void setQueryTimeout(int seconds) {
        import std.exception : enforce;
        import ddbc.core : SQLException;

        checkClosed();
        enforce!SQLException(seconds >= 0, "The query timeout can't be negative");
        queryTimeoutSeconds = seconds;
    }

    /// ditto
    override int getQueryTimeout() {
        checkClosed();
        return queryTimeoutSeconds;
    }
}

/**
 * Which statement of a connection runs, or holds the connection with its result set: `Statement.cancel()` reads it
 * from another thread without the connection's lock, so that it cancels only its own statement (#247). Statements
 * are numbered by `newStatementSerial`.
 */
struct CurrentStatement {
    import core.atomic : atomicLoad, atomicStore;

    private shared ulong serial;

    /// The statement `s` starts a call (under the connection's lock).
    void set(ulong s) nothrow @nogc { atomicStore(serial, s); }

    /// No statement runs or holds the connection any more: a late cancel() of the last one does nothing, and doesn't
    /// stop the connection's own calls (commit, rollback, metadata).
    void clear() nothrow @nogc { atomicStore(serial, 0); }

    /// Whether `s` is the statement that runs, or holds the connection with its result set (from any thread).
    bool isCurrent(ulong s) const nothrow @nogc { return atomicLoad(serial) == s; }
}

/// A number for a new statement, unique in the process (see `CurrentStatement`).
ulong newStatementSerial() nothrow @nogc {
    import core.atomic : atomicOp;

    static shared ulong last;
    return atomicOp!"+="(last, 1);
}

/// The error of a call stopped by `Statement.cancel()`: SQLSTATE `57014` (query canceled), the same in every driver
/// (#247).
SQLException cancelledError(Throwable cause = null) {
    return makeSQLException("The statement was cancelled", "57014", 0, SQLErrorKind.other, cause);
}

unittest {
    CurrentStatement c;
    const a = newStatementSerial(), b = newStatementSerial();
    assert(a != b && !c.isCurrent(a));
    c.set(a);
    assert(c.isCurrent(a) && !c.isCurrent(b));
    auto e = cancelledError();
    assert(e.getSQLState() == "57014" && typeid(e) == typeid(SQLException));
}

/++
`a`, or a zero-length slice that is not null when `a` is a null array. An empty
value read from the database must not look like a NULL to the setters, which
bind a null array as NULL (#239); in D, `"".dup` and `new T[0]` are null arrays.
+/
T[] emptyNotNull(T)(T[] a) {
    return a !is null ? a : (new T[1])[0 .. 0];
}

///
@safe pure nothrow unittest {
    ubyte[] none;
    assert(emptyNotNull(none) !is null && emptyNotNull(none).length == 0);
    assert(emptyNotNull("".dup) !is null);
    string s = "abc";
    assert(emptyNotNull(s) is s);
}

/++
Whether `v` stands for NULL in `setVariant`: an empty `Variant`, which every driver's `getVariant` gives for a
NULL, or `Variant(null)` (#229). An empty string or array is not NULL; don't test `v == null`, which is true
for them too with recent compilers (Phobos 2.10x; not with 2.097).
+/
bool isNullVariant(const Variant v) {
    return !v.hasValue || v.type == typeid(typeof(null));
}

///
unittest {
    Variant empty, nul = null, emptyString = "", emptyArray = cast(ubyte[]) [], zero = 0;
    assert(isNullVariant(empty) && isNullVariant(nul));
    assert(!isNullVariant(emptyString) && !isNullVariant(emptyArray) && !isNullVariant(zero));
    assert(!isNullVariant(Variant(1.5)));
}

/++
Replaces a `const` or `immutable` value in `v` by a mutable copy, so that a
driver's `setVariant` recognizes it with `peek!T`, `convertsTo!T` or
`type == typeid(T)` (#238): `std.variant` doesn't, e.g.
`Variant(cast(immutable) Date(2019, 9, 15)).convertsTo!Date` is false.
Every driver's `setVariant` calls it first. It changes `v` only when it converts: assigning a
`Variant` a copy of itself wipes a value too large for its inline storage (a `Decimal`) with older
Phobos, as `x = unqualified(x)` did (#289).

Converted: `bool`, the integer, floating point and character types, `string`,
`Date`, `DateTime`, `TimeOfDay`, `SysTime`, `Duration`, `UUID` and `Decimal`;
arrays of `const` or `immutable` bytes and floating point numbers (a
`Variant` keeps an `immutable(ubyte[])` as `immutable(ubyte)[]`), copied with
`dup`; character arrays, as `string`, `wstring` or `dstring`.

Left as they are: `shared` values, enums (`std.variant` can't hand out the
value of an enum known only at run time), and the connectors' own types
(`Interval`, `MonthInterval`, ...): pass those unqualified.
+/
void unqualify(ref Variant v) {
    import std.datetime : Date, DateTime, Duration, SysTime, TimeOfDay;
    import std.meta : AliasSeq;
    import std.uuid : UUID;
    import dbwire.types.decimal : Decimal;

    static foreach (E; AliasSeq!(byte, ubyte, float, double)) {
        if (v.type == typeid(const(E)[]) || v.type == typeid(immutable(E)[])) {
            v = Variant(v.get!(const(E)[]).dup);
            return;
        }
    }
    static foreach (C; AliasSeq!(char, wchar, dchar)) {
        if (v.type == typeid(C[]) || v.type == typeid(const(C)[])) {
            v = Variant(v.get!(const(C)[]).idup);
            return;
        }
    }
    auto qualified = cast(TypeInfo_Const) v.type; // const, immutable (and shared, refused below)
    if (qualified is null || cast(TypeInfo_Shared) v.type !is null)
        return; // nothing to convert: v stays as it is
    auto base = qualified.base;
    static foreach (T; AliasSeq!(bool, byte, ubyte, short, ushort, int, uint, long, ulong, float, double, real,
            char, wchar, dchar, string, Date, DateTime, TimeOfDay, SysTime, Duration, UUID, Decimal)) {
        if (base == typeid(T)) {
            T copy = v.get!(const T);
            v = Variant(copy); // a new Variant: its payload is not v's
            return;
        }
    }
}

///
unittest {
    import std.datetime : Date;
    import std.variant : Variant;

    // an immutable Date: setVariant sees a Date
    Variant v = Variant(cast(immutable) Date(2019, 9, 15));
    assert(!v.convertsTo!Date);
    unqualify(v);
    assert(v.convertsTo!Date && v.get!Date == Date(2019, 9, 15));
}

unittest {
    import std.datetime : DateTime, Duration, SysTime, UTC, dur;
    import std.uuid : UUID;
    import std.variant : Variant;
    import dbwire.types.decimal : Decimal;

    static Variant converted(Variant x) {
        unqualify(x);
        return x;
    }

    auto n = converted(Variant(cast(const) 5L));
    assert(n.peek!long !is null && *n.peek!long == 5);
    immutable st = SysTime(DateTime(2019, 9, 15, 1, 2, 3), UTC());
    assert(converted(Variant(st)).get!SysTime == st);
    const dt = DateTime(2019, 9, 15, 1, 2, 3);
    assert(converted(Variant(dt)).type == typeid(DateTime));
    const uuid = UUID("8ab3060e-2cba-4f23-b74c-b52db3bdfb46");
    assert(converted(Variant(uuid)).type == typeid(UUID));
    const span = dur!"seconds"(5);
    assert(converted(Variant(span)).type == typeid(Duration));
    // arrays: the element type carries the qualifier
    immutable(ubyte[]) bytes = [1, 2];
    auto b = converted(Variant(bytes));
    assert(b.peek!(ubyte[]) !is null && *b.peek!(ubyte[]) == [1, 2]);
    const(byte)[] cb = [3];
    assert(converted(Variant(cb)).type == typeid(byte[]));
    const(double)[] vector = [1.5];
    assert(converted(Variant(vector)).type == typeid(double[]));
    const(char)[] chars = "xy";
    assert(converted(Variant(chars)).get!string == "xy");
    const(wchar)[] wide = "w"w;
    assert(converted(Variant(wide)).type == typeid(wstring));
    const(Decimal) d = Decimal.fromString("-1.25");
    auto cd = converted(Variant(d));
    assert(cd.peek!Decimal !is null && (*cd.peek!Decimal).toString() == "-1.25");
    // unqualified values, enums and shared values are left as they are
    assert(converted(Variant(7)).get!int == 7);
    assert(!converted(Variant()).hasValue);
    enum E { a }
    assert(converted(Variant(cast(const) E.a)).type == typeid(const(E)));
    shared int sh = 3;
    assert(converted(Variant(sh)).type == typeid(shared int));
}

// A value unqualify doesn't convert stays intact, also one too large for the Variant's inline storage: assigning a
// Variant a copy of itself (x = unqualified(x), as the drivers did) wiped it with older Phobos (#289)
unittest {
    import std.variant : Variant;
    import dbwire.types.decimal : Decimal;

    Variant big = Variant(Decimal.fromString("7.5"));
    unqualify(big);
    assert((*big.peek!Decimal).toString() == "7.5");
}

string copyCString(T)(const T* c, int actualLength = -1) if (is(T == char) || is (T == ubyte)) {
    const(T)* a = c;
    if(a is null)
        return null;
    
    if(actualLength == -1) {
        T[] ret;
        while(*a) {
            ret ~= *a;
            a++;
        }
        return cast(string)ret;
    } else {
        return cast(string)(a[0..actualLength].idup);
    }
    
}

SysTime parseSysTime(const string timestampString) @safe {
    try {
        import std.regex : match;
        if(match(timestampString, r"\d{4}-\D{3}-\d{2}.*")) {
            return SysTime.fromSimpleString(timestampString);
        } else if(match(timestampString, r".*[\+|\-]\d{1,2}:\d{1,2}|.*Z")) {
            return timestampString.canFind('-') ?
                SysTime.fromISOExtString(timestampString) :
                SysTime.fromISOString(timestampString);
        } else {
            return SysTime(parseDateTime(timestampString), UTC());
        }
    } catch (ConvException e) {
        // error("Could not parse " ~ timestampString ~ " to SysTime", e);
        throw new DateTimeException("Can not convert '" ~ timestampString ~ "' to SysTime");
    }
}

private static unittest {
    // Accept valid (as per D language) systime formats
    parseSysTime("2019-May-04 13:34:10.500Z");
    parseSysTime("2019-Jan-02 13:34:10-03:00");
    parseSysTime("2019-05-04T13:34:10.500Z");
    parseSysTime("2019-06-14T13:34:10.500+01:00");
    parseSysTime("2019-02-07T13:34:10Z");
    parseSysTime("2019-08-12T13:34:10+01:00");
    parseSysTime("2019-09-03T13:34:10");

    // Accept valid (as per D language) date & datetime timestamps (will default timezone as UTC)
    parseSysTime("2010-Dec-30 00:00:00");
    parseSysTime("2019-05-04 13:34:10");
    // parseSysTime("2019-05-08");

    // Accept non-standard (as per D language) timestamp formats
    //parseSysTime("2019-05-07 13:32"); // todo: handle missing seconds
    //parseSysTime("2019/05/07 13:32"); // todo: handle slash instead of hyphen
    //parseSysTime("2010-12-30 12:10:04.1+00"); // postgresql
}

DateTime parseDateTime(const string timestampString) @safe {
    try {
        import std.regex : match;
        if(match(timestampString, r"\d{8}T\d{6}")) {
            // ISO String: 'YYYYMMDDTHHMMSS'
            return DateTime.fromISOString(timestampString);
        } else if(match(timestampString, r"\d{4}-\D{3}-\d{2}.*")) {
            // Simple String 'YYYY-Mon-DD HH:MM:SS'
            return DateTime.fromSimpleString(timestampString);
        } else if(match(timestampString, r"\d{4}-\d{2}-\d{2}.*")) {
            // ISO ext string 'YYYY-MM-DDTHH:MM:SS'
            import std.string : translate;
            return DateTime.fromISOExtString(timestampString.translate( [ ' ': 'T' ] ));
        }
        throw new DateTimeException("Can not convert " ~ timestampString);
    } catch (ConvException e) {
        // error("Could not parse " ~ timestampString ~ " to SysTime", e);
        throw new DateTimeException("Can not convert '" ~ timestampString ~ "' to DateTime");
    }
}
private static unittest {
    // Accept valid (as per D language) datetime formats
    parseDateTime("20101230T000000");
    parseDateTime("2019-May-04 13:34:10");
    parseDateTime("2019-Jan-02 13:34:10");
    parseDateTime("2019-05-04T13:34:10");

    // Accept non-standard (as per D language) timestamp formats
    parseDateTime("2019-06-14 13:34:10"); // accept a non-standard variation (space instead of T)
    //parseDateTime("2019-05-07 13:32"); // todo: handle missing seconds
    //parseDateTime("2019/05/07 13:32"); // todo: handle slash instead of hyphen
}

TimeOfDay parseTimeoid(const string timeoid)
{
    string input = timeoid.dup;
    int hour, min, sec;
    formattedRead(input, "%s:%s:%s", &hour, &min, &sec);
    return TimeOfDay(hour, min, sec);
}

Date parseDateoid(const string dateoid)
{
    string input = dateoid.dup;
    int year, month, day;
    formattedRead(input, "%s-%s-%s", &year, &month, &day);
    return Date(year, month, day);
}

/**
 * For the drivers built on dbwire (PGNATIVE, MSSQL, ORACLE, ClickHouse): the `SQLException` for a connector error
 * whose SQLSTATE, error code and kind the driver has worked out (#246). A network failure or malformed data
 * (`ConnectionException`, `ProtocolException`) has closed the connection: its kind is `connection`, with SQLSTATE
 * `08006` unless the driver gave one.
 */
SQLException connectorError(DbException e, string msg, string sqlState = null, int errorCode = 0,
        SQLErrorKind kind = SQLErrorKind.other) {
    import dbwire.exception : ConnectionException, ProtocolException;

    if (cast(ConnectionException) e || cast(ProtocolException) e)
        return makeSQLException(msg, sqlState.length ? sqlState : "08006", errorCode, SQLErrorKind.connection, e);
    return makeSQLException(msg, sqlState, errorCode, kind, e);
}

/// The `SQLException` for a failure to open a connection: always of kind `connection`, with the server's SQLSTATE
/// (e.g. PostgreSQL's `28P01` for a rejected password) or `08001` ("unable to establish the connection").
SQLException connectFailure(DbException e, string sqlState = null, int errorCode = 0) {
    return makeSQLException(e.msg, sqlState.length ? sqlState : "08001", errorCode, SQLErrorKind.connection, e);
}

unittest {
    import ddbc.core : SQLNonTransientConnectionException, SQLTransactionRollbackException;
    import dbwire.exception : ClientException, ConnectionException, ProtocolException;

    auto e = connectorError(new ConnectionException("reset"), "reset - while executing SELECT 1");
    assert(cast(SQLNonTransientConnectionException) e && e.getSQLState() == "08006" && e.msg.length > 5);
    assert(cast(SQLNonTransientConnectionException) connectorError(new ProtocolException("bad packet"), "x"));
    e = connectorError(new ClientException("no such column"), "no such column");
    assert(typeid(e) == typeid(SQLException) && e.getSQLState() is null);
    e = connectorError(new ClientException("x"), "x", "40001", 1205, SQLErrorKind.transactionRollback);
    assert(cast(SQLTransactionRollbackException) e && e.getErrorCode() == 1205);
    e = connectFailure(new ConnectionException("refused"));
    assert(cast(SQLNonTransientConnectionException) e && e.getSQLState() == "08001" && e.msg == "refused");
}
