/**
 * DDBC - D DataBase Connector - abstraction layer for RDBMS access, with interface similar to JDBC.
 *
 * Source file ddbc/drivers/oracleddbc.d.
 *
 * DDBC driver for Oracle Database, built on the pure-D native client oracle-native
 * (https://code.dlang.org/packages/oracle-native): Oracle Net (TNS/TTC) in D, no Instant Client,
 * no OCI, no ODBC and no C libraries at build time. Enabled by the `ORACLE` configuration
 * (version `USE_ORACLE`).
 *
 * URL format:
 * ---
 * oracle://host[:port]/service_name?user=name,password=secret
 * oracle://host[:port]/service_name?user=name,password=secret,secure=true,tls_ca_file=ca.pem
 * ---
 * `oracle://` URLs use this driver when it is compiled in (and the ODBC driver otherwise). The
 * port defaults to 1521; the path is the service name (`sid=...` connects by SID instead).
 * Parameters are the options of oracle-native connection strings (`secure`, `tls_ca_file`,
 * `time_zone`, `fetch_size`, `statement_cache_size`, `lob_locators`, `connect_timeout`,
 * `io_mode`, `oob` for out-of-band breaks (see `cancel()`), ...), plus `username`, `uid` and
 * `pwd`; the ODBC parameters `driver` and `dsn` are ignored. `auto_commit` sets the initial
 * auto-commit mode (on by default).
 *
 * Oracle specifics:
 * $(UL
 *   $(LI Prepared statements take `?` placeholders (or Oracle's `:1`, `:name`, bound in order of
 *        their first appearance); statements are parsed once and reused from oracle-native's
 *        statement cache.)
 *   $(LI `executeUpdate(sql, insertId)` gives the value of a `RETURNING column INTO ?` clause:
 *        placeholders after `RETURNING ... INTO` that have no value are bound as outputs, and the
 *        first one becomes the insert id (a `long` when it is an integer, else a `string`).
 *        Without such a clause the insert id is empty: Oracle has no "last insert id".)
 *   $(LI Auto-commit commits after each statement that leaves changes; with auto-commit off,
 *        `commit()` and `rollback()` end the transaction. DDL commits implicitly in Oracle.)
 *   $(LI Isolation levels: `READ_COMMITTED` (the default) and `SERIALIZABLE`.)
 *   $(LI The catalog is the current schema (`ALTER SESSION SET CURRENT_SCHEMA`).)
 *   $(LI Empty strings are NULL in Oracle. `TimeOfDay` values are sent as a `DATE` on 1970-01-01.)
 *   $(LI Result sets are streamed and forward-only; running another statement on the connection
 *        while a result set is open reads the rest of that result set into memory first.)
 * )
 *
 * Copyright: Copyright 2026
 * License:   $(LINK www.boost.org/LICENSE_1_0.txt, Boost License 1.0).
 * Author:   Vadim Lopatin
 */
module ddbc.drivers.oracleddbc;

import ddbc.common;
import ddbc.core;

version (USE_ORACLE)
{
    pragma(msg, "DDBC will use Oracle driver (oracle-native)");

    import core.time : Duration;
    import std.conv : ConvException, to;
    import std.datetime : Date, DateTime, TimeOfDay;
    import std.datetime.systime : SysTime;
    import std.exception : enforce;
    import std.uni : toLower;
    import std.variant : Variant;

    import OR = oracle;
    import oracle.params : findPlaceholders, rewritePlaceholders;
    import dbwire.exception : DbException;
    import dbwire.io.backend : IoLock, backendFor;
    import ddbc.drivers.utils : connectFailure, connectorError, CurrentStatement, isNullVariant, newStatementSerial,
        QueryTimeoutProperty, unqualify;

    /// Translates oracle-native errors into `SQLException`s.
    private T translate(T)(lazy T action, string context = null)
    {
        try
            return action();
        catch (SQLException e)
            throw e;
        catch (DbException e)
            throw oraError(e, context.length ? e.msg ~ " - while executing " ~ context : e.msg);
    }

    /**
     * The `SQLException` for an oracle-native error: the ORA number, and for the errors generic code can act on a
     * SQLSTATE and a class (#246): ORA-00060 (deadlock) and ORA-08177 (can't serialize) → 40001; ORA-00054
     * (resource busy), ORA-30006 (WAIT timeout), ORA-02049 (distributed lock timeout) and oracle-native's call
     * timeout → HYT00; a session-fatal error (ORA-00028, ORA-03113, ...) → 08006; ORA-01013 from a cancel → 57014.
     * An error under ORA-00604 (it stopped recursive SQL) or ORA-12801 (parallel query server) is classified by the
     * error behind it, oracle-native's `causeCode`; the error code stays the server's 604 or 12801, and the chained
     * `ServerException` (`next`) has the `causeCode` (#297).
     */
    private SQLException oraError(DbException e, string msg)
    {
        if (cast(OR.StatementTimeoutException) e)
            return makeSQLException(msg, "HYT00", 1013, SQLErrorKind.timeout, e);
        if (auto server = cast(OR.ServerException) e)
        {
            const code = server.code;
            if (server.sessionLost)
                return makeSQLException(msg, "08006", code, SQLErrorKind.connection, e);
            switch (server.causeCode)
            {
            case 60:
            case 8177:
                return makeSQLException(msg, "40001", code, SQLErrorKind.transactionRollback, e);
            case 54:
            case 2049:
            case 30006:
                return makeSQLException(msg, "HYT00", code, SQLErrorKind.timeout, e);
            case 1013:
                return makeSQLException(msg, "57014", code, SQLErrorKind.other, e);
            default:
                return makeSQLException(msg, null, code, SQLErrorKind.other, e);
            }
        }
        return connectorError(e, msg);
    }

    unittest
    {
        auto e = oraError(new OR.ServerException(60, "ORA-00060: deadlock detected"), "deadlock");
        assert(cast(SQLTransactionRollbackException) e && e.getSQLState() == "40001" && e.getErrorCode() == 60);
        assert(cast(SQLTimeoutException) oraError(new OR.ServerException(30006, "ORA-30006"), "wait"));
        e = oraError(new OR.StatementTimeoutException("ORA-01013: user requested cancel", "1 sec"), "timeout");
        assert(cast(SQLTimeoutException) e && e.getErrorCode() == 1013);
        e = oraError(new OR.ServerException(1013, "ORA-01013: user requested cancel"), "cancel");
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() == "57014");
        // errors that stopped recursive SQL: by the error behind ORA-00604, with the code 604 kept (#297)
        enum recursive = "ORA-00604: Error occurred at recursive SQL level 1. Check subsequent errors.\n";
        e = oraError(new OR.ServerException(604, recursive ~ "ORA-01013: User requested cancel of current operation."),
                "cancel");
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() == "57014" && e.getErrorCode() == 604);
        e = oraError(new OR.ServerException(604, recursive ~ "ORA-00060: deadlock detected"), "deadlock");
        assert(cast(SQLTransactionRollbackException) e && e.getSQLState() == "40001" && e.getErrorCode() == 604);
        e = oraError(new OR.ServerException(604, recursive ~ "ORA-00028: your session has been killed"), "killed");
        assert(cast(SQLNonTransientConnectionException) e && e.getErrorCode() == 604);
        e = oraError(new OR.ServerException(604, recursive ~ "ORA-00942: table or view does not exist"), "other");
        assert(e.getSQLState() is null && e.getErrorCode() == 604);
        e = oraError(new OR.ServerException(604, recursive ~ "ORA-06512: at \"SYS.TRG\", line 3\nORA-01013: cancel"),
                "backtrace");
        assert(e.getSQLState() == "57014" && e.getErrorCode() == 604);
        e = oraError(new OR.ServerException(12_801, "ORA-12801: error signaled in parallel query server P000\n"
                ~ "ORA-01013: user requested cancel of current operation"), "parallel");
        assert(e.getSQLState() == "57014" && e.getErrorCode() == 12_801);
        // the call timeout under ORA-00604: still a timeout (oracle-native raises StatementTimeoutException)
        e = oraError(new OR.StatementTimeoutException(recursive ~ "ORA-01013: user requested cancel", "1 sec"),
                "timeout");
        assert(cast(SQLTimeoutException) e && e.getSQLState() == "HYT00" && e.getErrorCode() == 1013);
        e = oraError(new OR.ServerException(28, "ORA-00028: your session has been killed"), "killed");
        assert(cast(SQLNonTransientConnectionException) e && e.getErrorCode() == 28);
        e = oraError(new OR.ServerException(942, "ORA-00942: table or view does not exist"), "no table");
        assert(typeid(e) == typeid(SQLException) && e.getSQLState() is null && e.getErrorCode() == 942);
    }

    /**
     * Connection options from a DDBC URL (`oracle://`, parameters already extracted) and its
     * parameters. `autoCommit` receives the `auto_commit` parameter (default true): the driver
     * implements auto-commit itself, so the mode can change on an open connection.
     */
    OR.ConnectionOptions optionsFromUrl(string url, const string[string] params, out bool autoCommit)
    {
        import std.algorithm.searching : findSplit, startsWith;
        import std.string : indexOf, lastIndexOf;

        string rest = stripDdbcPrefix(url);
        const scheme = rest.indexOf("://");
        enforce!SQLException(scheme > 0, "Not an Oracle URL: it has no ://");
        rest = rest[scheme + 3 .. $];
        auto path = rest.findSplit("/");
        string hostPart = path[0];
        string[string] p;
        if (path[2].length)
            p["service_name"] = path[2];
        // host, host:port, [v6]:port
        string host = hostPart, port;
        if (hostPart.startsWith("["))
        {
            const close = hostPart.indexOf(']');
            enforce!SQLException(close > 0, "Invalid host in the URL: missing ]");
            host = hostPart[1 .. close];
            if (close + 1 < hostPart.length && hostPart[close + 1] == ':')
                port = hostPart[close + 2 .. $];
        }
        else if (hostPart.lastIndexOf(':') > 0)
        {
            const colon = hostPart.lastIndexOf(':');
            host = hostPart[0 .. colon];
            port = hostPart[colon + 1 .. $];
        }
        if (host.length)
            p["host"] = host;
        if (port.length)
            p["port"] = port;

        autoCommit = true;
        foreach (key, value; params)
        {
            switch (key.toLower)
            {
            case "user":
            case "username":
            case "uid":
                p["user"] = value;
                break;
            case "password":
            case "pwd":
                p["password"] = value;
                break;
            case "database":
            case "service":
            case "service_name":
                p["service_name"] = value;
                break;
            case "auto_commit":
            case "autocommit":
                switch (value.toLower)
                {
                case "true":
                case "yes":
                case "1":
                    autoCommit = true;
                    break;
                case "false":
                case "no":
                case "0":
                    autoCommit = false;
                    break;
                default:
                    throw new SQLException("Invalid value '" ~ value ~ "' for '" ~ key ~ "'");
                }
                break;
            case "driver":
            case "dsn":
                break; // ODBC driver selection: not used
            default:
                p[key] = value;
            }
        }
        try
            return OR.ConnectionOptions.fromParams(p);
        catch (DbException e)
            throw oraError(e, e.msg);
    }

    unittest
    {
        bool autoCommit;
        auto o = optionsFromUrl("ddbc:oracle://db1:1522/FREEPDB1", [
            "username": "scott", "pwd": "tiger", "driver": "Oracle ODBC", "fetch_size": "500"
        ], autoCommit);
        assert(o.host == "db1" && o.port == 1522 && o.serviceName == "FREEPDB1");
        assert(o.user == "scott" && o.password == "tiger" && o.fetchSize == 500 && autoCommit);
        o = optionsFromUrl("oracle://[::1]/XE", ["user": "app", "auto_commit": "false"], autoCommit);
        assert(o.host == "::1" && o.serviceName == "XE" && o.user == "app" && !autoCommit && !o.autoCommit);
        // the I/O mode: `io_mode`, or `io` for short, as in every native driver
        import dbwire.io.backend : IoMode;
        assert(optionsFromUrl("oracle://h/S", ["io_mode": "vibe"], autoCommit).ioMode == IoMode.vibe);
        assert(optionsFromUrl("oracle://h/S", ["io": "auto"], autoCommit).ioMode == IoMode.auto_);
        // out-of-band breaks: opt-in (oracle-native 0.7)
        assert(!optionsFromUrl("oracle://h/S", null, autoCommit).oob);
        assert(optionsFromUrl("oracle://h/S", ["oob": "true"], autoCommit).oob);
        bool failed;
        try
            optionsFromUrl("oracle://db", ["no_such_option": "1"], autoCommit);
        catch (SQLException)
            failed = true;
        assert(failed);
    }

    /// Maps an Oracle column type to the closest `SqlType`.
    SqlType fromOracleType(const OR.ColumnInfo c)
    {
        alias T = OR.OracleType;
        const national = c.charsetForm == OR.CharsetForm.nchar;
        switch (c.type)
        {
        case T.number:
            if (c.scale == 0 && c.precision > 0)
                return c.precision <= 9 ? SqlType.INTEGER : c.precision <= 18 ? SqlType.BIGINT : SqlType.NUMERIC;
            return c.scale == -127 && c.precision > 0 ? SqlType.DOUBLE : SqlType.NUMERIC; // FLOAT(p)
        case T.binaryFloat:
            return SqlType.FLOAT;
        case T.binaryDouble:
            return SqlType.DOUBLE;
        case T.varchar:
            return national ? SqlType.NVARCHAR : SqlType.VARCHAR;
        case T.char_:
            return national ? SqlType.NCHAR : SqlType.CHAR;
        case T.long_:
            return SqlType.LONGVARCHAR;
        case T.raw:
            return SqlType.VARBINARY;
        case T.longRaw:
            return SqlType.LONGVARBINARY;
        case T.clob:
            return national ? SqlType.NCLOB : SqlType.CLOB;
        case T.blob:
            return SqlType.BLOB;
        case T.date:
        case T.timestamp:
        case T.timestampTz:
        case T.timestampLtz:
            return SqlType.DATETIME;
        case T.boolean:
            return SqlType.BOOLEAN;
        default:
            return SqlType.OTHER; // ROWID, intervals, BFILE, objects, JSON, VECTOR
        }
    }

    /// Maps the type of a parameter to the closest `SqlType`.
    private SqlType parameterSqlType(const OR.Parameter p)
    {
        OR.ColumnInfo c;
        c.type = p.type;
        return p.type == OR.OracleType.number ? SqlType.NUMERIC : fromOracleType(c);
    }

    /// The parameter for a NULL of the given `SqlType`.
    private OR.Parameter nullParameter(int sqlType)
    {
        switch (sqlType)
        {
        case SqlType.BIGINT:
        case SqlType.INTEGER:
        case SqlType.SMALLINT:
        case SqlType.TINYINT:
        case SqlType.BIT:
        case SqlType.BOOLEAN:
        case SqlType.DECIMAL:
        case SqlType.NUMERIC:
            return OR.Parameter.nullOf!long;
        case SqlType.DOUBLE:
            return OR.Parameter.nullOf!double;
        case SqlType.FLOAT:
            return OR.Parameter.nullOf!float;
        case SqlType.DATE:
        case SqlType.TIME:
        case SqlType.DATETIME:
            return OR.Parameter.nullOf!DateTime;
        case SqlType.BLOB:
        case SqlType.VARBINARY:
        case SqlType.LONGVARBINARY:
            return OR.Parameter.nullOf!(ubyte[]);
        default:
            return OR.Parameter.nullOf!string;
        }
    }

    /// Whether `c` holds character data.
    private bool isText(const OR.ColumnInfo c)
    {
        alias T = OR.OracleType;
        return c.type == T.varchar || c.type == T.char_ || c.type == T.long_ || c.type == T.clob;
    }

    /// Builds result set metadata from the columns of a result.
    private ResultSetMetaData createMetadata(const(OR.ColumnInfo)[] columns)
    {
        alias T = OR.OracleType;
        ColumnMetadataItem[] items;
        foreach (c; columns)
        {
            auto item = new ColumnMetadataItem();
            item.name = c.name;
            item.label = c.name;
            item.typeName = translate(c.typeText());
            item.type = fromOracleType(c);
            item.isNullable = c.nullable ? 1 : 0;
            item.isSearchable = c.type != T.clob && c.type != T.blob && c.type != T.bfile && c.type != T.long_
                && c.type != T.longRaw;
            item.isWritable = true;
            item.isCaseSensitive = isText(c);
            item.isSigned = c.type == T.number || c.type == T.binaryFloat || c.type == T.binaryDouble;
            if (c.type == T.number)
            {
                item.precision = c.precision;
                item.scale = c.scale == -127 ? 0 : c.scale;
            }
            else if (c.type == T.timestamp || c.type == T.timestampTz || c.type == T.timestampLtz)
                item.scale = c.scale;
            if (c.type == T.varchar || c.type == T.char_)
                item.displaySize = cast(int) c.maxSize;
            else if (c.type == T.raw)
                item.displaySize = cast(int) c.bufferSize;
            items ~= item;
        }
        return new ResultSetMetaDataImpl(items);
    }

    /// A placeholder-free form of an insert id: a `long` for integers, else the text.
    private Variant insertIdOf(OR.Value v)
    {
        if (v.isNull)
            return Variant();
        const text = translate(v.getString());
        try
            return Variant(text.to!long);
        catch (ConvException)
            return Variant(text);
    }

    /// DDBC connection to Oracle Database.
    class OracleConnection : ddbc.core.Connection, ConnectionValidator, ConnectionResetter
    {
    private:
        OR.Connection ora;
        IoLock driverLock;
        OracleStatement[] activeStatements;
        OracleResultSet activeResultSet; // streaming result set holding the server connection
        CurrentStatement current; // the statement that ran last, for Statement.cancel() (#247)
        Duration defaultCallTimeout; // the call timeout of the URL, for statements without a query timeout
        bool closed;
        bool autoCommit = true;
        TransactionIsolation isolation = TransactionIsolation.READ_COMMITTED;

        /// Throws `SQLNonTransientConnectionException` (08003) if the connection was closed: by `close()`, or with
        /// `andServer` also by the server or the network (#246).
        void checkClosed(bool andServer = true)
        {
            if (closed)
                throw makeSQLException("Connection is already closed", "08003", 0, SQLErrorKind.connection);
            if (andServer && !ora.isOpen)
                throw makeSQLException("The connection was closed by the server or the network", "08003", 0,
                        SQLErrorKind.connection);
        }

        /// Runs `sql` (no result set) with the lock held, after freeing the server connection.
        void run(string sql)
        {
            lock();
            scope (exit)
                unlock();
            prepareForStatement();
            translate(ora.exec(sql), sql);
        }

        /// In auto-commit mode, commits what the last call left uncommitted. Call with the lock held.
        void commitIfAuto()
        {
            if (autoCommit && activeResultSet is null && ora.inTransaction)
                translate(ora.commit());
        }

    public:
        /**
         * Opens a connection.
         * Params:
         *   url = `oracle://host:port/service_name` (optionally prefixed with `ddbc:`), with
         *         parameters after `?` separated by commas.
         *   params = additional parameters, e.g. `user` and `password`.
         */
        this(string url, string[string] params)
        {
            // keys ignore case; the keys that name one option (optionsFromUrl) are canonical before merging (#215)
            static string[string] aliases()
            {
                return ["user": "user", "username": "user", "uid": "user", "password": "password", "pwd": "password",
                    "database": "service_name", "service": "service_name", "service_name": "service_name",
                    "auto_commit": "auto_commit", "autocommit": "auto_commit",
                    // oracle-native's own synonyms (OR.ConnectionOptions.fromParams)
                    "server": "server", "server_type": "server", "pool_connection_class": "pool_connection_class",
                    "cclass": "pool_connection_class", "pool_purity": "pool_purity", "purity": "pool_purity",
                    "proxy_client": "proxy_client", "proxy_client_name": "proxy_client", "secure": "secure",
                    "tcps": "secure", "tls_ca_file": "tls_ca_file", "ssl_ca": "tls_ca_file",
                    "wallet_location": "wallet_location", "my_wallet_directory": "wallet_location",
                    "fetch_size": "fetch_size", "arraysize": "fetch_size", "connect_timeout": "connect_timeout",
                    "transport_connect_timeout": "connect_timeout"];
            }

            checkUrlHost(url);
            string[string] all = mergeUrlParams(url, params, true, aliases());
            auto options = optionsFromUrl(url, all, autoCommit);
            try
            {
                driverLock = backendFor(options.ioMode).newLock();
                ora = new OR.Connection(options);
                defaultCallTimeout = ora.callTimeout;
            }
            catch (DbException e)
            {
                auto server = cast(OR.ServerException) e;
                throw connectFailure(e, null, server is null ? 0 : server.code); // ORA-01017: invalid credentials
            }
        }

        /// The underlying oracle-native connection, for features ddbc does not cover (e.g. LOB locators, array DML).
        OR.Connection getNativeConnection()
        {
            checkClosed(false);
            return ora;
        }

        override DialectType getDialectType()
        {
            return DialectType.PLSQL;
        }

        void lock()
        {
            driverLock.lock();
        }

        void unlock()
        {
            driverLock.unlock();
        }

        /// Whether the connection still works, checked with oracle-native's ping (`ConnectionValidator`;
        /// the connection pool calls it before it hands out an idle connection). A connection
        /// with an unfinished result set doesn't count as working: the rest isn't read for it.
        override bool isValid()
        {
            import dbwire.exception : DbException;

            if (closed)
                return false;
            lock();
            scope (exit)
                unlock();
            if (activeResultSet !is null)
                return false;
            try
            {
                ora.ping();
                return true;
            }
            catch (DbException e)
                return false;
            catch (SQLException e)
                return false;
        }

        /// The active result set ended or let go of the connection: no statement holds it any more (#247).
        void resultSetDone()
        {
            activeResultSet = null;
            current.clear();
        }

        /// Frees the server connection before another statement runs on it: an unfinished
        /// result set is read into memory. An error in its rows (a fetch that fails at row N, a cancel, a lost
        /// session) goes to its reader, from `next()` after the rows read before it, not to the statement that
        /// needs the connection (#244). Call with the lock held.
        void prepareForStatement()
        {
            if (activeResultSet is null)
                return;
            auto rs = activeResultSet;
            try
                rs.bufferRemaining();
            catch (Exception e)
            {
                if (rs.failure is null || !ora.isOpen)
                    throw e; // not an error in its rows, or one that closed the connection: the caller needs it
            }
            resultSetDone();
        }

        void onStatementClosed(OracleStatement stmt)
        {
            import std.algorithm.mutation : remove;
            import std.algorithm.searching : countUntil;

            const i = activeStatements.countUntil!(s => s is stmt);
            if (i >= 0)
                activeStatements = activeStatements.remove(i);
        }

        override void close()
        {
            checkClosed(false); // also after the server closed it: frees the driver's resources
            foreach (stmt; activeStatements.dup)
            {
                try
                    stmt.close();
                catch (Exception)
                {
                    // the connection goes away anyway
                }
            }
            ora.close();
            closed = true;
        }

        override void commit()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            prepareForStatement();
            translate(ora.commit());
        }

        override void rollback()
        {
            checkClosed(false);
            if (!ora.isOpen)
                return; // after the server closed the connection: nothing to do, its transaction is gone (#246)
            lock();
            scope (exit)
                unlock();
            prepareForStatement();
            translate(ora.rollback());
        }

        /// Ends an open transaction, also one left open with auto-commit on: the connection pool calls it when
        /// the connection is returned (#245).
        void resetForPool()
        {
            checkClosed(false);
            if (!ora.isOpen)
                return;
            if (activeResultSet !is null)
            {
                // the user is gone: drop the unread rows instead of reading them into memory
                lock();
                scope (exit)
                    unlock();
                if (activeResultSet !is null)
                    activeResultSet.release();
            }
            if (!autoCommit || ora.inTransaction)
                rollback();
        }

        override bool getAutoCommit()
        {
            return autoCommit;
        }

        /// Switching auto-commit on commits the open transaction.
        override void setAutoCommit(bool autoCommit)
        {
            checkClosed();
            if (autoCommit == this.autoCommit)
                return;
            lock();
            scope (exit)
                unlock();
            if (autoCommit)
            {
                prepareForStatement();
                if (ora.inTransaction)
                    translate(ora.commit());
            }
            this.autoCommit = autoCommit;
        }

        override TransactionIsolation getTransactionIsolation()
        {
            return isolation;
        }

        /// `READ_COMMITTED` or `SERIALIZABLE` (`ALTER SESSION SET ISOLATION_LEVEL`): Oracle has no other levels.
        override void setTransactionIsolation(TransactionIsolation level)
        {
            checkClosed();
            string name;
            switch (level)
            {
            case TransactionIsolation.READ_COMMITTED:
                name = "READ COMMITTED";
                break;
            case TransactionIsolation.SERIALIZABLE:
                name = "SERIALIZABLE";
                break;
            default:
                throw new SQLException("Oracle supports only the READ_COMMITTED and SERIALIZABLE isolation levels, not "
                        ~ to!string(level));
            }
            run("ALTER SESSION SET ISOLATION_LEVEL = " ~ name);
            isolation = level;
        }

        /// The current schema.
        override string getCatalog()
        {
            checkClosed();
            lock();
            scope (exit)
                unlock();
            prepareForStatement();
            return translate(ora.queryValue!string("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual"));
        }

        /// Sets the current schema: names that are not plain identifiers are quoted (and so case-sensitive).
        override void setCatalog(string catalog)
        {
            import std.algorithm.searching : all;
            import std.array : replace;
            import std.ascii : isAlpha, isAlphaNum;

            checkClosed();
            const plain = catalog.length && isAlpha(catalog[0])
                && catalog.all!(c => isAlphaNum(c) || c == '_' || c == '$' || c == '#');
            run("ALTER SESSION SET CURRENT_SCHEMA = " ~ (plain ? catalog : "\"" ~ catalog.replace("\"", "") ~ "\""));
        }

        /// Whether the connection is closed: by `close()`, or by the server or the network (a killed session, a
        /// broken socket), which shows after a call on it failed (#248).
        override bool isClosed()
        {
            return closed || !ora.isOpen;
        }

        override Statement createStatement()
        {
            checkClosed();
            auto stmt = new OracleStatement(this);
            activeStatements ~= stmt;
            return stmt;
        }

        override PreparedStatement prepareStatement(string query)
        {
            checkClosed();
            auto stmt = new OraclePreparedStatement(this, query);
            activeStatements ~= stmt;
            return stmt;
        }
    }

    /// DDBC statement on an Oracle connection.
    class OracleStatement : Statement
    {
    protected:
        OracleConnection conn;
        OracleResultSet resultSet;
        bool closed;
        immutable ulong serial; // for cancel(): see CurrentStatement

        void checkClosed()
        {
            enforce!SQLException(!closed, "Statement is already closed");
        }

        /// Starts a statement: checks state, takes the lock, frees the server connection.
        void begin()
        {
            checkClosed();
            conn.checkClosed();
            conn.lock();
            scope (failure)
                conn.unlock(); // the callers unlock only after begin() returns (#242)
            conn.prepareForStatement();
            closeResultSet();
            applyTimeout();
            conn.current.set(serial);
        }

        /// Ends a statement started by begin(): the URL's call timeout again for the connection's other calls
        /// (commit, rollback, metadata). Without a result set that holds the connection, the statement's cancel()
        /// no longer reaches it (#247).
        void end()
        {
            conn.ora.callTimeout = conn.defaultCallTimeout;
            if (conn.activeResultSet is null)
                conn.current.clear();
            conn.unlock();
        }

        /// Sets the call timeout of the next call (an execution, or a fetch of more rows) to the query timeout, or
        /// to the URL's call timeout without one (#247). Call with the lock held.
        void applyTimeout()
        {
            import core.time : seconds;

            conn.ora.callTimeout = queryTimeoutSeconds > 0 ? queryTimeoutSeconds.seconds : conn.defaultCallTimeout;
        }

        ddbc.core.ResultSet wrap(OR.QueryResult result, string sql)
        {
            resultSet = new OracleResultSet(this, result);
            resultSet.sql = sql;
            conn.activeResultSet = resultSet;
            resultSet.start(); // the first row, or the end
            return resultSet;
        }

        /// Runs `sql` with `params` (`RETURNING ... INTO` targets bound as outputs), giving the
        /// first returned value as `insertId`. Call with the lock held.
        int update(string sql, const OR.Parameter[] params, out Variant insertId)
        {
            auto result = translate(conn.ora.query(sql, params), sql);
            if (result.columns.length)
                translate(result.close()); // a query: its rows are not wanted
            const n = result.rowCount;
            auto outputs = translate(result.outputs);
            if (outputs.length && outputs[0].values.length)
                insertId = insertIdOf(outputs[0].values[0]);
            // the statement is done: neither its query timeout nor its cancel() may stop the commit (#247)
            conn.ora.callTimeout = conn.defaultCallTimeout;
            conn.current.clear();
            conn.commitIfAuto();
            return n > int.max ? int.max : cast(int) n;
        }

    public:
        this(OracleConnection conn)
        {
            this.conn = conn;
            serial = newStatementSerial();
        }

        mixin QueryTimeoutProperty;

        /// Cancels the call this statement runs, or the fetch its result set waits for (a break; #247). The server
        /// notices it when it polls for one, every few seconds in a row-lock wait or `DBMS_SESSION.SLEEP`; with
        /// `oob=true` in the URL, out-of-band breaks stop such waits at once, where the server and the connection
        /// allow (see oracle-native).
        override void cancel()
        {
            auto ora = conn.ora;
            if (closed || ora is null || !conn.current.isCurrent(serial))
                return;
            translate(ora.cancel());
        }

        override DialectType getDialectType()
        {
            return conn.getDialectType();
        }

        OracleConnection getConnection()
        {
            checkClosed();
            return conn;
        }

        override ddbc.core.ResultSet executeQuery(string query)
        {
            begin();
            scope (exit)
                end();
            return wrap(translate(conn.ora.query(query), query), query);
        }

        override int executeUpdate(string query)
        {
            Variant ignored;
            return executeUpdate(query, ignored);
        }

        /++
        `insertId` is the first value of a `RETURNING column INTO ?` clause (a `long` for integers,
        else a `string`); its placeholders are bound as outputs. Empty without such a clause.
        +/
        override int executeUpdate(string query, out Variant insertId)
        {
            begin();
            scope (exit)
                end();
            size_t count;
            const text = rewritePlaceholders(query, count);
            const placeholders = findPlaceholders(text);
            OR.Parameter[] outputs;
            foreach (name; placeholders.names)
            {
                import std.algorithm.searching : canFind;

                enforce!SQLException(placeholders.returning.canFind(name),
                        "Placeholder :" ~ name ~ " has no value (use a prepared statement)");
                outputs ~= OR.Parameter.output!string;
            }
            return update(text, outputs, insertId);
        }

        void closeResultSet()
        {
            if (resultSet !is null)
            {
                resultSet.release();
                resultSet = null;
            }
        }

        override void close()
        {
            if (closed)
                return;
            conn.lock();
            scope (exit)
                conn.unlock();
            closeResultSet();
            closed = true;
            conn.onStatementClosed(this);
        }
    }

    /// DDBC prepared statement: `?` placeholders become Oracle bind variables.
    class OraclePreparedStatement : OracleStatement, PreparedStatement
    {
    private:
        string sql; // as given
        string text; // with `?` rewritten to `:1`, `:2`, ...
        bool[] returning; // which placeholders are RETURNING ... INTO targets
        OR.Parameter[] params;
        bool[] set;
        ResultSetMetaData lastMetadata;

        void setParam(int index, lazy OR.Parameter value)
        {
            checkClosed();
            enforce!SQLException(index >= 1 && index <= params.length,
                    "Parameter index out of range: " ~ to!string(index));
            params[index - 1] = translate(value);
            set[index - 1] = true;
        }

        /// The parameters to send: unset `RETURNING ... INTO` targets become outputs.
        OR.Parameter[] binds()
        {
            auto result = params.dup;
            foreach (i, s; set)
            {
                if (s)
                    continue;
                enforce!SQLException(returning[i], "Parameter " ~ to!string(i + 1) ~ " is not set");
                result[i] = OR.Parameter.output!string;
            }
            return result;
        }

    public:
        this(OracleConnection conn, string query)
        {
            import std.algorithm.searching : canFind;

            super(conn);
            sql = query;
            size_t count;
            text = rewritePlaceholders(query, count);
            const placeholders = findPlaceholders(text);
            foreach (name; placeholders.names)
                returning ~= placeholders.returning.canFind(name);
            params = new OR.Parameter[placeholders.names.length];
            set = new bool[placeholders.names.length];
        }

        override DialectType getDialectType()
        {
            return conn.getDialectType();
        }

        override ddbc.core.ResultSet executeQuery()
        {
            auto b = binds();
            begin();
            scope (exit)
                end();
            auto rs = wrap(translate(conn.ora.query(text, b), sql), sql);
            lastMetadata = rs.getMetaData();
            return rs;
        }

        override int executeUpdate()
        {
            Variant ignored;
            return executeUpdate(ignored);
        }

        /// `insertId` is the first value of a `RETURNING column INTO ?` clause whose placeholder has no value.
        override int executeUpdate(out Variant insertId)
        {
            auto b = binds();
            begin();
            scope (exit)
                end();
            return update(text, b, insertId);
        }

        // Plain statement methods remain available on a prepared statement
        override ddbc.core.ResultSet executeQuery(string query)
        {
            return super.executeQuery(query);
        }

        override int executeUpdate(string query)
        {
            return super.executeUpdate(query);
        }

        override int executeUpdate(string query, out Variant insertId)
        {
            return super.executeUpdate(query, insertId);
        }

        /// Metadata of the last result; available after `executeQuery()`.
        override ResultSetMetaData getMetaData()
        {
            checkClosed();
            enforce!SQLException(lastMetadata !is null, "The result can be described only after executeQuery()");
            return lastMetadata;
        }

        /// Parameter count and the types given by the setters so far.
        override ParameterMetaData getParameterMetaData()
        {
            checkClosed();
            ParameterMetaDataItem[] items;
            foreach (i, p; params)
            {
                auto item = new ParameterMetaDataItem();
                item.type = set[i] ? parameterSqlType(p) : SqlType.OTHER;
                item.isNullable = 1;
                items ~= item;
            }
            return new ParameterMetaDataImpl(items);
        }

        override void clearParameters()
        {
            checkClosed();
            params[] = OR.Parameter.init;
            set[] = false;
        }

        override void setFloat(int parameterIndex, float x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setDouble(int parameterIndex, double x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as the NUMBER 1 or 0.
        override void setBoolean(int parameterIndex, bool x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setLong(int parameterIndex, long x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setInt(int parameterIndex, int x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setShort(int parameterIndex, short x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setByte(int parameterIndex, byte x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setBytes(int parameterIndex, byte[] x)
        {
            setUbytes(parameterIndex, cast(ubyte[]) x);
        }

        override void setUlong(int parameterIndex, ulong x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setUint(int parameterIndex, uint x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setUshort(int parameterIndex, ushort x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setUbyte(int parameterIndex, ubyte x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as RAW (LONG RAW above 32767 bytes); an empty array is NULL in Oracle.
        override void setUbytes(int parameterIndex, ubyte[] x)
        {
            setParam(parameterIndex, x is null ? OR.Parameter.nullOf!(ubyte[]) : OR.Parameter.of(x));
        }

        /// Sent as an exact NUMBER (up to 40 significant digits).
        override void setDecimal(int parameterIndex, Decimal x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as VARCHAR2 (LONG above 32767 bytes); an empty string is NULL in Oracle.
        override void setString(int parameterIndex, string x)
        {
            setParam(parameterIndex, x is null ? OR.Parameter.nullOf!string : OR.Parameter.of(x));
        }

        /// Sent as TIMESTAMP WITH TIME ZONE: the exact point in time.
        override void setSysTime(int parameterIndex, SysTime x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as DATE.
        override void setDateTime(int parameterIndex, DateTime x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as DATE (midnight).
        override void setDate(int parameterIndex, Date x)
        {
            setParam(parameterIndex, OR.Parameter.of(x));
        }

        /// Sent as a DATE on 1970-01-01 (Oracle has no time-of-day type).
        override void setTime(int parameterIndex, TimeOfDay x)
        {
            setParam(parameterIndex, OR.Parameter.of(DateTime(Date(1970, 1, 1), x)));
        }

        override void setVariant(int parameterIndex, Variant x)
        {
            unqualify(x); // a const or immutable value (#238, #289)
            if (isNullVariant(x)) { // both forms of NULL: empty, as getVariant gives it, and Variant(null) (#229)
                setNull(parameterIndex);
                return;
            }
            if (auto v = x.peek!TimeOfDay)
                setTime(parameterIndex, *v);
            else if (auto v = x.peek!(byte[]))
                setBytes(parameterIndex, *v);
            else
                setParam(parameterIndex, OR.Parameter.of(x));
        }

        override void setNull(int parameterIndex)
        {
            setParam(parameterIndex, OR.Parameter.nullOf!string);
        }

        override void setNull(int parameterIndex, int sqlType)
        {
            setParam(parameterIndex, nullParameter(sqlType));
        }

        override string toString()
        {
            return sql;
        }
    }

    /**
     * Forward-only result set over a streamed Oracle result (rows arrive in batches of
     * `fetch_size`). When another statement needs the connection, the remaining rows are read into
     * memory (`bufferRemaining`).
     */
    class OracleResultSet : ResultSetImpl
    {
    private:
        OracleStatement stmt;
        OR.QueryResult result;
        const(OR.ColumnInfo)[] columns;
        ResultSetMetaData metadata;
        OR.Value[] current;
        OR.Value[][] buffered; // rows read ahead
        bool started; // the result's front row has been taken
        int rowNumber; // 1-based; 0 = before the first row
        bool exhausted; // all rows were read from the server
        bool afterLast;
        bool closed;
        bool lastIsNull;
        Exception failure; // an error while reading rows ahead: thrown by next() after the buffered rows
        string sql; // for error messages
        int[string] columnIndex;

        void checkClosed()
        {
            enforce!SQLException(!closed, "Result set is already closed");
        }

        /// Reads the next row from the server into `buffered`; false at the end. Call with the lock held.
        /// An error in the rows ends the result set and is kept in `failure` (#244) when oracle-native has read
        /// the response to its end, or closed the connection; otherwise (a call from the wrong thread) the result
        /// set stays active. Other exceptions (vibe.d's InterruptException) propagate unchanged.
        bool readAhead()
        {
            if (exhausted)
                return false;
            try
            {
                bool atEnd;
                {
                    stmt.applyTimeout(); // a fetch of more rows is a call of its own
                    scope (exit)
                        stmt.conn.ora.callTimeout = stmt.conn.defaultCallTimeout; // not for commitIfAuto
                    if (started)
                        result.popFront();
                    started = true;
                    atEnd = result.empty;
                }
                if (atEnd)
                {
                    exhausted = true;
                    if (stmt.conn.activeResultSet is this)
                    {
                        stmt.conn.resultSetDone();
                        stmt.conn.commitIfAuto();
                    }
                    return false;
                }
                auto row = result.front;
                auto values = new OR.Value[row.length];
                foreach (i; 0 .. row.length)
                    values[i] = row[i]; // the bytes are immutable: they stay valid
                buffered ~= values;
                return true;
            }
            catch (DbException e)
            {
                auto error = oraError(e, sql.length ? e.msg ~ " - while executing " ~ sql : e.msg);
                auto conn = stmt.conn;
                if (conn.ora.isBusy)
                    throw error; // the response wasn't read: the rows can still be read, or the result closed
                exhausted = true;
                if (conn.activeResultSet is this)
                {
                    conn.resultSetDone();
                    if (conn.ora.isOpen)
                    {
                        // in auto-commit mode, ends what the query held (the locks of a SELECT ... FOR UPDATE)
                        try
                            conn.commitIfAuto();
                        catch (Exception)
                        {
                            // the query's error is the one reported
                        }
                    }
                }
                failure = error;
                throw error;
            }
        }

        OR.Value cell(int columnIndex)
        {
            checkClosed();
            enforce!SQLException(columnIndex >= 1 && columnIndex <= columns.length,
                    "Column index out of bounds: " ~ to!string(columnIndex));
            enforce!SQLException(rowNumber > 0 && !afterLast, "No current row in result set");
            auto v = current[columnIndex - 1];
            lastIsNull = v.isNull;
            return v;
        }

        T integer(T)(int columnIndex)
        {
            const v = cell(columnIndex);
            if (lastIsNull)
                return 0;
            static if (is(T == ulong))
            {
                const d = translate(v.getDecimal());
                enforce!SQLException(d == d.rescaled(0), "Value of column "
                        ~ to!string(columnIndex) ~ " is not an integer");
                const b = d.rescaled(0).unscaled.toBigInt();
                enforce!SQLException(b >= 0 && b <= ulong.max, "Value of column " ~ to!string(columnIndex)
                        ~ " does not fit ulong");
                import std.format : format;

                return format("%d", b).to!ulong;
            }
            else
            {
                const n = translate(v.getLong());
                enforce!SQLException(n >= T.min && n <= T.max, "Value of column " ~ to!string(columnIndex)
                        ~ " does not fit " ~ T.stringof);
                return cast(T) n;
            }
        }

    public:
        this(OracleStatement stmt, OR.QueryResult result)
        {
            this.stmt = stmt;
            this.result = result;
            columns = result.columns;
            metadata = createMetadata(columns);
            foreach (i, c; columns)
                columnIndex[c.name.toLower] = cast(int) i + 1;
        }

        /// Reads the first row ahead (or reaches the end). Call with the lock held.
        void start()
        {
            readAhead();
        }

        /// Reads the rest of the result into memory, freeing the server connection. Call with the lock held.
        void bufferRemaining()
        {
            if (closed)
                return;
            while (readAhead())
            {
            }
        }

        /// Called when the statement closes this result set: drops the unread rows.
        void release()
        {
            if (closed)
                return;
            closed = true;
            if (!exhausted)
            {
                try
                    result.close();
                catch (Exception)
                {
                    // the result is abandoned anyway
                }
                exhausted = true;
            }
            if (stmt.conn.activeResultSet is this)
            {
                stmt.conn.resultSetDone();
                try
                    stmt.conn.commitIfAuto();
                catch (Exception)
                {
                    // reported by the next statement
                }
            }
            buffered = null;
            current = null;
        }

        override ResultSetMetaData getMetaData()
        {
            checkClosed();
            return metadata;
        }

        /// Closing twice does nothing, as in JDBC (pods' ranges and their copies close the same result, #220).
        override void close()
        {
            if (closed)
                return;
            auto conn = stmt.conn;
            conn.lock();
            scope (exit)
                conn.unlock();
            release();
            if (stmt.resultSet is this)
                stmt.resultSet = null;
        }

        override bool next()
        {
            checkClosed();
            if (afterLast)
                return false;
            if (!buffered.length && !exhausted)
            {
                auto conn = stmt.conn;
                conn.lock();
                scope (exit)
                    conn.unlock();
                try
                    readAhead();
                catch (Exception e)
                {
                    if (failure !is null)
                    {
                        current = null;
                        afterLast = true; // reported here; no current row: the getters refuse, later calls return false
                    }
                    throw e;
                }
            }
            if (buffered.length)
            {
                current = buffered[0];
                buffered = buffered[1 .. $];
                rowNumber++;
                return true;
            }
            current = null;
            afterLast = true;
            if (failure !is null)
                throw failure; // the rows ended with an error, met while another statement read them ahead
            rowNumber++;
            return false;
        }

        /// Moves to the first row; possible only before or on it (forward-only result).
        override bool first()
        {
            checkClosed();
            if (rowNumber == 0)
                return next();
            enforce!SQLException(rowNumber == 1 && !afterLast,
                    "Oracle result sets are forward-only: cannot return to the first row");
            return true;
        }

        override bool isFirst()
        {
            checkClosed();
            return rowNumber == 1 && !afterLast;
        }

        override bool isLast()
        {
            checkClosed();
            if (rowNumber == 0 || afterLast)
                return false;
            if (buffered.length)
                return false;
            if (failure !is null)
                return false; // the rows end with an error, which next() reports
            auto conn = stmt.conn;
            conn.lock();
            scope (exit)
                conn.unlock();
            try
                return !readAhead();
            catch (SQLException e)
            {
                if (failure is null)
                    throw e;
                return false; // stored in `failure`: next() reports it
            }
        }

        override int findColumn(string columnName)
        {
            checkClosed();
            if (auto p = columnName.toLower in columnIndex)
                return *p;
            throw new SQLException("Column " ~ columnName ~ " not found");
        }

        /// Numbers (non-zero is true), BOOLEAN, and the texts `true`/`false`, `1`/`0`, `Y`/`N`.
        override bool getBoolean(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? false : translate(v.getBool());
        }

        override ubyte getUbyte(int columnIndex)
        {
            return integer!ubyte(columnIndex);
        }

        override byte getByte(int columnIndex)
        {
            return integer!byte(columnIndex);
        }

        override short getShort(int columnIndex)
        {
            return integer!short(columnIndex);
        }

        override ushort getUshort(int columnIndex)
        {
            return integer!ushort(columnIndex);
        }

        override int getInt(int columnIndex)
        {
            return integer!int(columnIndex);
        }

        override uint getUint(int columnIndex)
        {
            return integer!uint(columnIndex);
        }

        override long getLong(int columnIndex)
        {
            return integer!long(columnIndex);
        }

        override ulong getUlong(int columnIndex)
        {
            return integer!ulong(columnIndex);
        }

        override double getDouble(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? 0 : translate(v.getDouble());
        }

        override float getFloat(int columnIndex)
        {
            return cast(float) getDouble(columnIndex);
        }

        override byte[] getBytes(int columnIndex)
        {
            return cast(byte[]) getUbytes(columnIndex);
        }

        /// RAW, LONG RAW and BLOB as they are; text as UTF-8.
        override ubyte[] getUbytes(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? null : translate(v.getBytes()).dup;
        }

        override string getString(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? null : translate(v.getString());
        }

        /// Exact for NUMBER, with the column's scale for `NUMBER(p, s)`; floats and text convert.
        override Decimal getDecimal(int columnIndex)
        {
            const v = cell(columnIndex);
            if (lastIsNull)
                return Decimal.init;
            auto d = translate(v.getDecimal());
            const c = v.column;
            if (c.type == OR.OracleType.number && c.precision > 0 && c.scale > 0 && d.scale < c.scale)
                d = d.rescaled(c.scale); // NUMBER(12,2): 12.5 as 12.50
            return d;
        }

        /// The exact point in time: WITH TIME ZONE in its zone; DATE and TIMESTAMP as UTC.
        override SysTime getSysTime(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? SysTime.init : translate(v.getSysTime());
        }

        override DateTime getDateTime(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? DateTime.init : translate(v.getDateTime());
        }

        override Date getDate(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? Date.init : translate(v.getDate());
        }

        /// The time of day of a DATE or TIMESTAMP.
        override TimeOfDay getTime(int columnIndex)
        {
            const v = cell(columnIndex);
            return lastIsNull ? TimeOfDay.init : translate(v.getTime());
        }

        override Variant getVariant(int columnIndex)
        {
            const v = cell(columnIndex);
            return translate(v.getVariant());
        }

        override bool wasNull()
        {
            checkClosed();
            return lastIsNull;
        }

        override bool isNull(int columnIndex)
        {
            cell(columnIndex);
            return lastIsNull;
        }

        override Statement getStatement()
        {
            checkClosed();
            return stmt;
        }

        override int getRow()
        {
            checkClosed();
            return rowNumber;
        }

        /// Rows read ahead and held in memory.
        override ulong getFetchSize()
        {
            checkClosed();
            return buffered.length + (rowNumber > 0 && !afterLast ? 1 : 0);
        }
    }

    /// DDBC driver for Oracle Database, registered as `oracle`.
    class OracleDriver : Driver
    {
        /// A URL for `host:port` and service name `serviceName`.
        public static string generateUrl(string host = "localhost", ushort port = 1521, string serviceName = null)
        {
            return "ddbc:oracle://" ~ host ~ ":" ~ to!string(port) ~ "/" ~ serviceName;
        }

        /// Parameters with the user name and password.
        public static string[string] setUserAndPassword(string username, string password)
        {
            string[string] params;
            params["user"] = username;
            params["password"] = password;
            return params;
        }

        override ddbc.core.Connection connect(string url, string[string] params)
        {
            return new OracleConnection(url, params);
        }
    }

    shared static this()
    {
        DriverFactory.registerDriverFactory("oracle", delegate() { return new OracleDriver(); });
    }
}
