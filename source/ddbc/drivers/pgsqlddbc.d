/**
 * DDBC - D DataBase Connector - abstraction layer for RDBMS access, with interface similar to JDBC.
 *
 * Source file ddbc/drivers/pgsqlddbc.d.
 *
 * DDBC library attempts to provide implementation independent interface to different databases.
 *
 * Set of supported RDBMSs can be extended by writing Drivers for particular DBs.
 * Currently it only includes MySQL driver.
 *
 * JDBC documentation can be found here:
 * $(LINK http://docs.oracle.com/javase/1.5.0/docs/api/java/sql/package-summary.html)$(BR)
 *
 * This module contains implementation of PostgreSQL Driver
 *
 *
 * You can find usage examples in unittest{} sections.
 *
 * Copyright: Copyright 2013
 * License:   $(LINK www.boost.org/LICENSE_1_0.txt, Boost License 1.0).
 * Author:   Vadim Lopatin
 */
module ddbc.drivers.pgsqlddbc;


version(USE_PGSQL) {
    pragma(msg, "DDBC will use PGSQL driver");

    import std.algorithm;
    import std.conv;
    import std.datetime : Date, DateTime, TimeOfDay;
    import std.datetime.date;
    import std.datetime.systime;
    import std.datetime.timezone : UTC;
    import core.time : dur, Duration;
    import std.exception : enforce;
    static if (__traits(compiles, (){ import std.logger; } )) {
        import std.logger;
    } else {
        import std.experimental.logger;
    }
    import std.stdio;
    import std.string;
    import std.variant;
    import std.array;
    import core.sync.mutex;

    import ddbc.common;
    import ddbc.core;
    import derelict.pq.pq;
    //import ddbc.drivers.pgsql;
    import ddbc.drivers.utils;

    // Postgresql Object ID types, which can be checked for query result columns.
    // See: https://github.com/postgres/postgres/blob/master/src/include/catalog/pg_type.dat
    const int BOOLOID = 16;
    const int BYTEAOID = 17;
    const int CHAROID = 18;
    const int NAMEOID = 19;
    const int INT8OID = 20;
    const int INT2OID = 21;
    const int INT2VECTOROID = 22;
    const int INT4OID = 23;
    const int REGPROCOID = 24;
    const int TEXTOID = 25;
    const int OIDOID = 26;
    const int TIDOID = 27;
    const int XIDOID = 28;
    const int CIDOID = 29;
    const int OIDVECTOROID = 30;
    const int JSONOID = 114;
    const int JSONBOID = 3802;
    const int XMLOID = 142;
    const int PGNODETREEOID = 194;
    const int POINTOID = 600;
    const int LSEGOID = 601;
    const int PATHOID = 602;
    const int BOXOID = 603;
    const int POLYGONOID = 604;
    const int LINEOID = 628;
    const int FLOAT4OID = 700;
    const int FLOAT8OID = 701;
    const int ABSTIMEOID = 702;
    const int RELTIMEOID = 703;
    const int TINTERVALOID = 704;
    const int UNKNOWNOID = 705;
    const int CIRCLEOID = 718;
    const int CASHOID = 790;
    const int MACADDROID = 829;
    const int INETOID = 869;
    const int CIDROID = 650;
    const int INT4ARRAYOID = 1007;
    const int TEXTARRAYOID = 1009;
    const int FLOAT4ARRAYOID = 1021;
    const int ACLITEMOID = 1033;
    const int CSTRINGARRAYOID = 1263;
    const int BPCHAROID = 1042;
    const int VARCHAROID = 1043;
    const int DATEOID = 1082;
    const int TIMEOID = 1083;
    const int TIMESTAMPOID = 1114;
    const int TIMESTAMPTZOID = 1184;
    const int INTERVALOID = 1186;
    const int TIMETZOID = 1266;
    const int BITOID = 1560;
    const int VARBITOID = 1562;
    const int NUMERICOID = 1700;
    const int REFCURSOROID = 1790;
    const int REGPROCEDUREOID = 2202;
    const int REGOPEROID = 2203;
    const int REGOPERATOROID = 2204;
    const int REGCLASSOID = 2205;
    const int REGTYPEOID = 2206;
    const int REGTYPEARRAYOID = 2211;
    const int UUIDOID = 2950;
    const int TSVECTOROID = 3614;
    const int GTSVECTOROID = 3642;
    const int TSQUERYOID = 3615;
    const int REGCONFIGOID = 3734;
    const int REGDICTIONARYOID = 3769;
    const int INT4RANGEOID = 3904;
    const int RECORDOID = 2249;

    /// The PostgreSQL name (`pg_type.typname`) of a built-in type, or "" for others.
    string pgTypeName(int oid) {
        switch (oid) {
            case BOOLOID: return "bool";
            case BYTEAOID: return "bytea";
            case CHAROID: return "char";
            case NAMEOID: return "name";
            case INT8OID: return "int8";
            case INT2OID: return "int2";
            case INT4OID: return "int4";
            case TEXTOID: return "text";
            case OIDOID: return "oid";
            case JSONOID: return "json";
            case XMLOID: return "xml";
            case FLOAT4OID: return "float4";
            case FLOAT8OID: return "float8";
            case CASHOID: return "money";
            case MACADDROID: return "macaddr";
            case INETOID: return "inet";
            case CIDROID: return "cidr";
            case BPCHAROID: return "bpchar";
            case VARCHAROID: return "varchar";
            case DATEOID: return "date";
            case TIMEOID: return "time";
            case TIMESTAMPOID: return "timestamp";
            case TIMESTAMPTZOID: return "timestamptz";
            case INTERVALOID: return "interval";
            case TIMETZOID: return "timetz";
            case BITOID: return "bit";
            case VARBITOID: return "varbit";
            case NUMERICOID: return "numeric";
            case UUIDOID: return "uuid";
            case JSONBOID: return "jsonb";
            case RECORDOID: return "record";
            case 1000: return "_bool";
            case 1005: return "_int2";
            case 1007: return "_int4";
            case 1009: return "_text";
            case 1014: return "_bpchar";
            case 1015: return "_varchar";
            case 1016: return "_int8";
            case 1021: return "_float4";
            case 1022: return "_float8";
            case 1231: return "_numeric";
            case 2951: return "_uuid";
            default: return "";
        }
    }

    /// The closest `SqlType` of a PostgreSQL type.
    SqlType pgSqlType(int oid) {
        switch (oid) {
            case BOOLOID: return SqlType.BOOLEAN;
            case INT2OID: return SqlType.SMALLINT;
            case INT4OID: case OIDOID: return SqlType.INTEGER;
            case INT8OID: return SqlType.BIGINT;
            case FLOAT4OID: return SqlType.FLOAT;
            case FLOAT8OID: return SqlType.DOUBLE;
            case NUMERICOID: return SqlType.NUMERIC;
            case CHAROID: case BPCHAROID: return SqlType.CHAR;
            case VARCHAROID: case TEXTOID: case NAMEOID: return SqlType.VARCHAR;
            case BYTEAOID: return SqlType.VARBINARY;
            case DATEOID: return SqlType.DATE;
            case TIMEOID: case TIMETZOID: return SqlType.TIME;
            case TIMESTAMPOID: case TIMESTAMPTZOID: return SqlType.DATETIME;
            case BITOID: case VARBITOID: return SqlType.BIT;
            default: return SqlType.OTHER;
        }
    }

    /// Whether a PostgreSQL type is a signed number.
    bool pgIsSigned(int oid) {
        return oid == INT2OID || oid == INT4OID || oid == INT8OID || oid == FLOAT4OID || oid == FLOAT8OID
            || oid == NUMERICOID || oid == CASHOID;
    }

    /// Parses a value the server sent as text, e.g. a numeric, for a numeric getter.
    /// Integer targets accept a fractional part of zeros ("12.00").
    T parseText(T)(string s, int columnIndex) {
        import std.algorithm.searching : all;
        import std.string : indexOf;
        import std.traits : isFloatingPoint;

        try {
            static if (isFloatingPoint!T)
                return to!T(s);
            else {
                string whole = s;
                const dot = s.indexOf('.');
                if (dot >= 0) {
                    if (!s[dot + 1 .. $].all!(c => c == '0'))
                        throw new ConvException("fractional");
                    whole = s[0 .. dot];
                }
                return to!T(whole);
            }
        } catch (ConvException) {
            throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " value '" ~ s ~ "' to "
                ~ T.stringof);
        }
    }

    unittest {
        assert(pgTypeName(NUMERICOID) == "numeric" && pgTypeName(1007) == "_int4" && pgTypeName(16451) == "");
        assert(pgSqlType(NUMERICOID) == SqlType.NUMERIC && pgSqlType(INETOID) == SqlType.OTHER);
        assert(parseText!double("1.25", 1) == 1.25 && parseText!long("-12.00", 1) == -12);
        assert(parseText!ulong("18446744073709551615", 1) == ulong.max);
        import std.exception : assertThrown;
        assertThrown!SQLException(parseText!long("1.5", 1));
        assertThrown!SQLException(parseText!int("$12.50", 1));
    }
    const int RECORDARRAYOID = 2287;
    const int CSTRINGOID = 2275;
    const int ANYOID = 2276;
    const int ANYARRAYOID = 2277;
    const int VOIDOID = 2278;
    const int TRIGGEROID = 2279;
    const int EVTTRIGGEROID = 3838;
    const int LANGUAGE_HANDLEROID = 2280;
    const int INTERNALOID = 2281;
    const int OPAQUEOID = 2282;
    const int ANYELEMENTOID = 2283;
    const int ANYNONARRAYOID = 2776;
    const int ANYENUMOID = 3500;
    const int FDW_HANDLEROID = 3115;
    const int ANYRANGEOID = 3831;

    string bytesToBytea(byte[] bytes) {
        return ubytesToBytea(cast(ubyte[])bytes);
    }

    /// The fractional seconds of a timestamp's text (`2019-09-15 15:18:51.25`), to 100 ns; zero without any.
    private Duration fractionOf(string s) {
        import std.string : indexOf;

        const dot = s.indexOf('.');
        if (dot < 0)
            return Duration.zero;
        long hnsecs;
        int digits;
        foreach (c; s[dot + 1 .. $]) {
            if (c < '0' || c > '9')
                break;
            if (digits < 7) {
                hnsecs = hnsecs * 10 + (c - '0');
                digits++;
            }
        }
        for (; digits < 7; digits++)
            hnsecs *= 10;
        return dur!"hnsecs"(hnsecs);
    }

    unittest {
        assert(fractionOf("2019-09-15 15:18:51") == Duration.zero);
        assert(fractionOf("2019-09-15 15:18:51.25") == dur!"msecs"(250));
        assert(fractionOf("2019-09-15 15:18:51.123456") == dur!"usecs"(123_456));
    }

    // null (bound as NULL) for a null array; an empty bytea for an empty one (#239)
    string ubytesToBytea(ubyte[] bytes) {
        if (bytes is null)
            return null;
        char[] res;
        res.assumeSafeAppend;
        res ~= "\\x";
        immutable static char[16] hex_digits = ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F'];
        foreach(b; bytes) {
            res ~= hex_digits[(b >> 4) & 0x0F];
            res ~= hex_digits[b & 0x0F];
        }
        return cast(string)res;
    }

    byte[] byteaToBytes(string s) {
        return cast(byte[])byteaToUbytes(s);
    }

    private static int fromHexDigit(char ch, int defValue = -1) {
        if (ch >= '0' && ch <= '9')
            return ch - '0';
        if (ch >= 'A' && ch <= 'F')
            return ch - 'A' + 10;
        if (ch >= 'a' && ch <= 'f')
            return ch - 'a' + 10;
        return defValue;
    }
    // never a null array: an empty bytea must not look like a NULL to setUbytes (#239)
    ubyte[] byteaToUbytes(string s) {
        if (s is null || !s.length)
            return emptyNotNull!ubyte(null);
        ubyte[] res;
        if (s.length >= 2 && s[0] == '\\' && s[1] == 'x') { // \\x alone: an empty bytea (#239)
            // hex string format
            for (int i = 2; i + 1 < s.length; i += 2) {
                int d1 = fromHexDigit(s[i], 0);
                int d2 = fromHexDigit(s[i + 1], 0);
                res ~= cast(ubyte)((d1 << 4) | (d2));
            }
        } else {
            // escaped string format
            bool lastBackSlash = 0;
            foreach(ch; s) {
                if (ch == '\\') {
                    if (lastBackSlash) {
                        res ~= '\\';
                        lastBackSlash = false;
                    } else {
                        lastBackSlash = true;
                    }
                } else {
                    if (lastBackSlash) {
                        if (ch == '0') {
                            res ~= 0;
                        } else if (ch == 'r') {
                            res ~= '\r';
                        } else if (ch == 'n') {
                            res ~= '\n';
                        } else if (ch == 't') {
                            res ~= '\t';
                        } else {
                        }
                    } else {
                        res ~= cast(byte)ch;
                    }
                    lastBackSlash = false;
                }
            }
        }
        return emptyNotNull(res);
    }

    class PGSQLConnection : ddbc.core.Connection, ConnectionResetter {
    private:
    	string url;
    	string[string] params;
    	string dbName;
    	string username;
    	string password;
    	string hostname;
    	int port = 5432;
    	PGconn * conn;
        PGcancel * cancelHandle; // for Statement.cancel() (#247)
        Mutex cancelLock; // guards cancelHandle: cancel() doesn't take the connection's lock, close() frees it
    	bool closed;
		bool autocommit = true;
        CurrentStatement current; // the statement that ran last, for Statement.cancel() (#247)
        shared bool cancelRequested; // Statement.cancel() was called for the running statement
        bool statementTimed; // the running statement has a query timeout: its 57014 is the timeout's
        int sessionTimeout; // the statement_timeout (seconds) the driver set; 0: the session's own; -1: unknown
        bool timeoutInBlock; // the driver set it inside a transaction block, whose rollback undoes it

        /**
         * Before a statement with the query timeout `seconds` (0: none), sets the server's `statement_timeout` when
         * it differs from what the driver set last (`RESET` for 0: the session's own value) (#247). A SET inside a
         * transaction block is undone when the block rolls back, so the value counts as unknown once that block
         * has ended (a `ROLLBACK TO SAVEPOINT` undoes it too, unnoticed). Call with the lock held, before
         * beginIfNeeded().
         */
        void applyQueryTimeout(int seconds) {
            const status = PQtransactionStatus(conn);
            if (timeoutInBlock && status == PQTRANS_IDLE) {
                sessionTimeout = -1; // committed or rolled back: unknown
                timeoutInBlock = false;
            }
            if (seconds == sessionTimeout || status == PQTRANS_INERROR) // (a failed block refuses the statement too)
                return;
            execCommand(seconds > 0 ? "SET statement_timeout = " ~ to!string(seconds * 1000L) : "RESET statement_timeout");
            sessionTimeout = seconds;
            timeoutInBlock = status != PQTRANS_IDLE;
        }
        bool useSsl = true;
    	Mutex mutex;


    	PGSQLStatement [] activeStatements;

    	void closeUnclosedStatements() {
    		PGSQLStatement [] list = activeStatements.dup;
    		foreach(stmt; list) {
    			stmt.close();
    		}
    	}

        void onStatementClosed(PGSQLStatement stmt) {
            myRemove(activeStatements, stmt);
        }

    	void checkClosed() {
    		if (closed)
    			throw makeSQLException("Connection is already closed", "08003", 0, SQLErrorKind.connection);
    	}

        /// libpq's message for the last failure on the connection.
        string errorMessage() {
            return copyCString(PQerrorMessage(conn));
        }

        /// The `SQLException` for a failed libpq call: the SQLSTATE of `res` (none when libpq returned no result),
        /// classified (#246). A FATAL error or a broken connection (`CONNECTION_BAD`) is a connection error.
        SQLException pqError(const(PGresult)* res, string msg) {
            import core.atomic : atomicLoad;

            string state = res is null ? null : copyCString(PQresultErrorField(res, PG_DIAG_SQLSTATE));
            const severity = res is null ? null : copyCString(PQresultErrorField(res, PG_DIAG_SEVERITY_NONLOCALIZED));
            if (state == "57014" && statementTimed && !atomicLoad(cancelRequested))
                return makeSQLException(msg, "HYT00", 0, SQLErrorKind.timeout); // the query timeout's (#247)
            auto kind = kindOfSqlState(state);
            if (PQstatus(conn) == CONNECTION_BAD || severity == "FATAL" || severity == "PANIC") {
                kind = SQLErrorKind.connection;
                if (state.length == 0)
                    state = "08006";
            }
            return makeSQLException(msg, state, 0, kind);
        }

        /// Throws `pqError(res, msg)` unless `ok`.
        void checkResult(bool ok, const(PGresult)* res, lazy string msg) {
            if (!ok)
                throw pqError(res, msg);
        }

        /// Runs a transaction command (BEGIN, COMMIT, ROLLBACK). Call with the lock held.
        void execCommand(string sql) {
            trace(sql);
            PGresult * res = PQexec(conn, std.string.toStringz(sql));
            checkResult(res !is null, res, "Failed to execute " ~ sql ~ ": " ~ errorMessage());
            scope(exit) PQclear(res);
            checkResult(PQresultStatus(res) == PGRES_COMMAND_OK, res, "Failed to execute " ~ sql ~ ": " ~ errorMessage());
        }

        /// Whether a transaction is open (or failed) on the server.
        bool inTransaction() {
            return PQtransactionStatus(conn) != PQTRANS_IDLE;
        }

        /// With auto-commit off, starts a transaction before a statement unless one is open: the connection doesn't
        /// sit "idle in transaction" between commit() and the next statement (#249). Call with the lock held.
        void beginIfNeeded() {
            if (!autocommit && PQtransactionStatus(conn) == PQTRANS_IDLE)
                execCommand("BEGIN");
        }

    public:

    	// db connections are DialectAware
		override DialectType getDialectType() {
			return DialectType.PGSQL;
		}

    	void lock() {
    		mutex.lock();
    	}

    	void unlock() {
    		mutex.unlock();
    	}

    	PGconn * getConnection() { return conn; }


    	this(string url, string[string] params) {
    		mutex = new Mutex();
            cancelLock = new Mutex();
    		this.url = url;
    		this.params = params;
    		//writeln("parsing url " ~ url);
            checkUrlHost(url);
            extractParamsFromURL(url, this.params);
    		string dbName = "";
    		ptrdiff_t firstSlashes = std.string.indexOf(url, "//");
    		ptrdiff_t lastSlash = std.string.lastIndexOf(url, '/');
    		ptrdiff_t hostNameStart = firstSlashes >= 0 ? firstSlashes + 2 : 0;
    		ptrdiff_t hostNameEnd = lastSlash >=0 && lastSlash > firstSlashes + 1 ? lastSlash : url.length;
    		if (hostNameEnd < url.length - 1) {
    			dbName = url[hostNameEnd + 1 .. $];
    		}
    		hostname = url[hostNameStart..hostNameEnd];
    		if (hostname.length == 0)
    			hostname = "localhost";
    		ptrdiff_t portDelimiter = std.string.indexOf(hostname, ":");
    		if (portDelimiter >= 0) {
    			string portString = hostname[portDelimiter + 1 .. $];
    			hostname = hostname[0 .. portDelimiter];
    			if (portString.length > 0)
    			{
    				try
    					port = to!int(portString);
    				catch (ConvException)
    					throw new SQLException("Invalid port in the URL"); // (its message may show a part of a password)
    			}
    			if (port < 1 || port > 65535)
    				port = 5432;
    		}
            if ("user" in this.params)
    		    username = this.params["user"];
            if ("password" in this.params)
    		    password = this.params["password"];
            if ("ssl" in this.params)
                useSsl = (this.params["ssl"] == "true");


    		//writeln("host " ~ hostname ~ " : " ~ to!string(port) ~ " db=" ~ dbName ~ " user=" ~ username ~ " pass=" ~ password);
            // TODO: support SSL param

    		const char ** keywords = [std.string.toStringz("host"), std.string.toStringz("port"), std.string.toStringz("dbname"), std.string.toStringz("user"), std.string.toStringz("password"), null].ptr;
    		const char ** values = [std.string.toStringz(hostname), std.string.toStringz(to!string(port)), std.string.toStringz(dbName), std.string.toStringz(username), std.string.toStringz(password), null].ptr;
    		//writeln("trying to connect");
    		conn = PQconnectdbParams(keywords, values, 0);
    		if(conn is null)
    			throw new SQLException("Cannot get Postgres connection");
    		if(PQstatus(conn) != CONNECTION_OK) {
    			const message = copyCString(PQerrorMessage(conn));
    			PQfinish(conn); // a failed attempt still allocates the handle (#249)
    			conn = null;
    			throw makeSQLException(message, "08001", 0, SQLErrorKind.connection);
    		}
    		closed = false;
            cancelHandle = PQgetCancel(conn); // for Statement.cancel() (#247)
    		setAutoCommit(true);
    		updateConnectionParams();
    	}

    	void updateConnectionParams() {
    		Statement stmt = createStatement();
    		scope(exit) stmt.close();
    		stmt.executeUpdate("SET NAMES 'utf8'");
    	}

    	override void close() {
    		checkClosed();

    		lock();
    		scope(exit) unlock();

    		closeUnclosedStatements();

    		closed = true; // before the handle goes: isClosed() reads it
    		auto handle = conn;
    		conn = null;
            cancelLock.lock();
            if (cancelHandle !is null) {
                PQfreeCancel(cancelHandle); // (not while cancel() uses it)
                cancelHandle = null;
            }
            cancelLock.unlock();
    		PQfinish(handle);
    	}

    	override void commit() {
    		checkClosed();

    		lock();
    		scope(exit) unlock();

            enforceNotFailed("commit");
            if (inTransaction())
                execCommand("COMMIT"); // with auto-commit off, the next statement starts a transaction
    	}

    	override Statement createStatement() {
    		checkClosed();

    		lock();
    		scope(exit) unlock();

    		PGSQLStatement stmt = new PGSQLStatement(this);
    		activeStatements ~= stmt;
    		return stmt;
    	}

    	PreparedStatement prepareStatement(string sql) {
    		checkClosed();

    		lock();
    		scope(exit) unlock();

    		PGSQLPreparedStatement stmt = new PGSQLPreparedStatement(this, sql);
    		activeStatements ~= stmt;
    		return stmt;
    	}

    	override string getCatalog() {
    		return dbName;
    	}

    	/// Sets the given catalog name in order to select a subspace of this Connection object's database in which to work.
    	override void setCatalog(string catalog) {
    		checkClosed();
    		if (dbName == catalog)
    			return;

    		lock();
    		scope(exit) unlock();

    		//conn.selectDB(catalog);
    		dbName = catalog;
    		// TODO:

    		throw new SQLException("Not implemented");
    	}

        /// Whether the connection is closed: by `close()`, or by the server or the network (a terminated backend, a
        /// broken socket), which shows after a call on it failed (#248).
    	override bool isClosed() {
    		return closed || conn is null || PQstatus(conn) == CONNECTION_BAD;
    	}

    	override void rollback() {
    		checkClosed();

    		lock();
    		scope(exit) unlock();

            if (inTransaction())
                execCommand("ROLLBACK"); // with auto-commit off, the next statement starts a transaction
    	}
        /// Ends an open transaction, also one started in SQL with auto-commit on: the connection pool calls it when
        /// the connection is returned (#245).
        void resetForPool() {
            checkClosed();
            if (PQtransactionStatus(conn) != PQTRANS_IDLE)
                rollback();
            if (sessionTimeout != 0) { // the last borrower's query timeout, or unknown (#247)
                lock();
                scope(exit) unlock();
                execCommand("RESET statement_timeout");
                sessionTimeout = 0;
                timeoutInBlock = false;
            }
        }

    	override bool getAutoCommit() {
    		return autocommit;
    	}

        /// After an error the server aborts the transaction: its COMMIT only rolls back, with no error (#241).
        /// Refuses that, so the caller learns the work is gone; rollback() ends the failed transaction.
        private void enforceNotFailed(string what) {
            if (PQtransactionStatus(conn) == PQTRANS_INERROR)
                throw new SQLException("Can't " ~ what ~ ": the transaction failed after an error and the server rolled "
                    ~ "back its work; call rollback() to continue", "25000", 0);
        }
    	override void setAutoCommit(bool autoCommit) {
    		checkClosed();
    		if (this.autocommit == autoCommit)
    			return;
    		lock();
    		scope(exit) unlock();

            if (autoCommit) {
                // switching auto-commit on commits the open transaction
                enforceNotFailed("switch auto-commit on (commit)");
                if (inTransaction())
                    execCommand("COMMIT");
            }
            // switched off, the next statement starts a transaction (#249)
            this.autocommit = autoCommit;
    	}

        override TransactionIsolation getTransactionIsolation() {
            checkClosed();
            lock();
            scope(exit) unlock();

            try {
                // directly, not through a statement: that would start a transaction (with auto-commit off), whose
                // level a later setTransactionIsolation() couldn't change (#249)
                PGresult * res = PQexec(conn, "SHOW TRANSACTION ISOLATION LEVEL");
                checkResult(res !is null, res, "Failed to read the isolation level: " ~ errorMessage());
                scope(exit) PQclear(res);
                checkResult(PQresultStatus(res) == PGRES_TUPLES_OK, res, "Failed to read the isolation level: "
                        ~ errorMessage());
                if (PQntuples(res) == 1 && PQnfields(res) == 1) {
                    switch (copyCString(PQgetvalue(res, 0, 0), PQgetlength(res, 0, 0))) {
                        case "read uncommitted":
                            return TransactionIsolation.READ_UNCOMMITTED;
                        case "repeatable read":
                            return TransactionIsolation.REPEATABLE_READ;
                        case "serializable":
                            return TransactionIsolation.SERIALIZABLE;
                        case "read committed":
                        default:  // Postgresql default
                            return TransactionIsolation.READ_COMMITTED;
                    }
                } else {
                    return TransactionIsolation.READ_COMMITTED;  // Postgresql default
                }
            } catch (SQLException e) {
                throw e;
            } catch (Exception e) {
                throw new SQLException(e);
            }
        }

        override void setTransactionIsolation(TransactionIsolation level) {
            checkClosed();
            lock();
            scope(exit) unlock();

            try {
                // the level of the following transactions, as in the native driver; directly, not through a
                // statement, which would start a transaction with auto-commit off (#249).
                // See https://www.postgresql.org/docs/current/sql-set-transaction.html
                string query = "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ";
                switch (level) {
                    case TransactionIsolation.READ_UNCOMMITTED:
                        query ~= "READ UNCOMMITTED";
                        break;
                    case TransactionIsolation.REPEATABLE_READ:
                        query ~= "REPEATABLE READ";
                        break;
                    case TransactionIsolation.SERIALIZABLE:
                        query ~= "SERIALIZABLE";
                        break;
                    case TransactionIsolation.READ_COMMITTED:
                    default:
                        query ~= "READ COMMITTED";
                        break;
                }
                execCommand(query);
            } catch (SQLException e) {
                throw e;
            } catch (Exception e) {
                throw new SQLException(e);
            }
        }
    }

    class PGSQLStatement : Statement {
    private:
    	PGSQLConnection conn;
    //	Command * cmd;
    //	ddbc.drivers.mysql.ResultSet rs;
    	PGSQLResultSet resultSet;

    	bool closed;
        immutable ulong serial; // for cancel(): see CurrentStatement

        /// Before the statement `sql` runs (lock held): the query timeout, the transaction, the cancel bookkeeping
        /// (#247). A statement that names `statement_timeout` (or resets everything) sets it itself: the session's
        /// value is then its own again, not the driver's.
        void startStatement(const(char)[] sql) {
            import core.atomic : atomicStore;
            import std.uni : asLowerCase;

            conn.applyQueryTimeout(queryTimeoutSeconds);
            auto lower = sql.asLowerCase;
            if (lower.canFind("statement_timeout") || lower.canFind("reset all") || lower.canFind("discard all")) {
                conn.sessionTimeout = 0;
                conn.timeoutInBlock = false;
            }
            conn.beginIfNeeded();
            // before current.set: a cancel() that sees this statement current must find its flag reset already
            atomicStore(conn.cancelRequested, false);
            conn.statementTimed = queryTimeoutSeconds > 0;
            conn.current.set(serial);
        }

        /// After the statement's call: libpq has its whole result, so its cancel() no longer reaches the connection.
        void endStatement() {
            conn.statementTimed = false;
            conn.current.clear();
        }

    public:
        mixin QueryTimeoutProperty;

        /**
         * Cancels what this statement runs (libpq's `PQcancel`; #247). The query timeout is the server's
         * `statement_timeout`, which the driver sets before a statement when it changes (one more round trip). It
         * stays on the session until then: `commit()` and metadata queries run under the last statement's timeout.
         */
        override void cancel() {
            import core.atomic : atomicStore;

            if (closed || conn.closed || !conn.current.isCurrent(serial))
                return;
            conn.cancelLock.lock();
            scope (exit)
                conn.cancelLock.unlock();
            auto handle = conn.cancelHandle;
            if (handle is null)
                return; // closed
            atomicStore(conn.cancelRequested, true);
            char[256] message;
            if (!PQcancel(handle, message.ptr, cast(int) message.length))
                throw new SQLException("The cancel request failed: " ~ copyCString(message.ptr));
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

    	this(PGSQLConnection conn) {
    		this.conn = conn;
            serial = newStatementSerial();
    	}

    	ResultSetMetaData createMetadata(PGresult * res) {
    		int rows = PQntuples(res);
    		int fieldCount = PQnfields(res);
    		ColumnMetadataItem[] list = new ColumnMetadataItem[fieldCount];
    		for(int i = 0; i < fieldCount; i++) {
    			ColumnMetadataItem item = new ColumnMetadataItem();
    			//item.schemaName = field.db;
    			item.name = copyCString(PQfname(res, i));
                //item.tableName = copyCString(PQftable(res, i));
    			int fmt = PQfformat(res, i);
    			const t = cast(int) PQftype(res, i);
    			item.label = copyCString(PQfname(res, i));
    			item.typeName = pgTypeName(t);
    			item.type = pgSqlType(t);
    			item.isSigned = pgIsSigned(t);
    			// The type modifier holds numeric(precision, scale) and varchar(length), plus 4
    			const mod = PQfmod(res, i);
    			if (mod >= 4 && t == NUMERICOID) {
    				item.precision = ((mod - 4) >> 16) & 0xFFFF;
    				item.scale = (mod - 4) & 0xFFFF;
    			} else if (mod >= 4 && (t == VARCHAROID || t == BPCHAROID)) {
    				item.precision = mod - 4;
    				item.displaySize = mod - 4;
    			}
    			list[i] = item;
    		}
    		return new ResultSetMetaDataImpl(list);
    	}
    	ParameterMetaData createParameterMetadata(int paramCount) {
            ParameterMetaDataItem[] res = new ParameterMetaDataItem[paramCount];
            for(int i = 0; i < paramCount; i++) {
    			ParameterMetaDataItem item = new ParameterMetaDataItem();
    			item.precision = 0;
    			item.scale = 0;
    			item.isNullable = true;
    			item.isSigned = true;
    			item.type = SqlType.VARCHAR;
    			res[i] = item;
    		}
    		return new ParameterMetaDataImpl(res);
    	}
    public:
    	PGSQLConnection getConnection() {
    		checkClosed();
    		return conn;
    	}

        // `fractions[col][row]`: the fractional seconds of `timestamp` values, which are DateTime (#228); only
        // timestamp columns get an array
        private void fillData(PGresult * res, ref Variant[][] data, ref Duration[][] fractions) {
            int rows = PQntuples(res);
            int fieldCount = PQnfields(res);
            int[] fmts = new int[fieldCount];
            int[] types = new int[fieldCount];
            for (int col = 0; col < fieldCount; col++) {
                fmts[col] = PQfformat(res, col);
                types[col] = cast(int)PQftype(res, col);
            }
            fractions = new Duration[][](fieldCount);
            foreach (col, t; types)
                if (t == TIMESTAMPOID)
                    fractions[col] = new Duration[rows];
            for (int row = 0; row < rows; row++) {
                Variant[] v = new Variant[fieldCount];
                for (int col = 0; col < fieldCount; col++) {
                    int n = PQgetisnull(res, row, col);
                    if (n != 0) {
                        v[col] = null;
                    } else {
                        int len = PQgetlength(res, row, col);
                        const ubyte * value = PQgetvalue(res, row, col);
                        int t = types[col];
                        //writeln("[" ~ to!string(row) ~ "][" ~ to!string(col) ~ "] type = " ~ to!string(t) ~ " len = " ~ to!string(len));
                        if (fmts[col] == 0) {
                            // text
                            string s = emptyNotNull(copyCString(value, len)); // "" is not NULL (#239)
                            //writeln("text: " ~ s);
                            switch(t) {
                                case INT4OID:
                                    v[col] = parse!int(s);
                                    break;
                                case BOOLOID:
                                    if( s == "true" || s == "t" || s == "1" )
                                        v[col] = true;
                                    else if( s == "false" || s == "f" || s == "0" )
                                        v[col] = false;
                                    else
                                        v[col] = parse!int(s) != 0;
                                    break;
                                case CHAROID:
                                    v[col] = cast(char)(s.length > 0 ? s[0] : 0);
                                    break;
                                case INT8OID:
                                    v[col] = parse!long(s);
                                    break;
                                case INT2OID:
                                    v[col] = parse!short(s);
                                    break;
                                case FLOAT4OID:
                                    v[col] = parse!float(s);
                                    break;
                                case FLOAT8OID:
                                    v[col] = parse!double(s);
                                    break;
                                case VARCHAROID:
                                case BPCHAROID:
                                case TEXTOID:
                                case NAMEOID:
                                    v[col] = s;
                                    break;
                                case BYTEAOID:
                                    v[col] = byteaToUbytes(s);
                                    break;
                                case TIMESTAMPOID:
                                    // infinity, BC dates, years beyond 9999: kept as text, so that only a getter
                                    // on this cell fails (with an SQLException), not the whole query (#228)
                                    try {
                                        v[col] = DateTime.fromISOExtString( s.translate( [ ' ': 'T' ] ).split( '.' ).front() );
                                        fractions[col][row] = fractionOf(s); // for getSysTime (#228)
                                    } catch (DateTimeException e) {
                                        v[col] = s;
                                    }
                                    break;
                                case TIMESTAMPTZOID:
                                    // as above; also offsets with seconds (local mean time of old dates)
                                    try
                                        v[col] = SysTime.fromISOExtString( s.translate( [ ' ': 'T' ] ) );
                                    catch (DateTimeException e)
                                        v[col] = s;
                                    break;
                                case TIMEOID:
                                    v[col] = parseTimeoid(s);
                                    break;
                                case DATEOID:
                                    v[col] = parseDateoid(s);
                                    break;
                                case UUIDOID:
                                    v[col] = s;
                                    break;
                                case JSONOID:
                                    v[col] = s;
                                    break;
                                case JSONBOID:
                                    v[col] = s;
                                    break;
                                case NUMERICOID:
                                    v[col] = s; // exact; the numeric getters parse it
                                    break;
                                default:
                                    // Arrays, inet, interval, enums, composite types, ...: the server's text
                                    v[col] = s;
                                    break;
                            }
                        } else {
                            // binary
                            //writeln("binary:");
                            byte[] b = new byte[len];
                            for (int i=0; i<len; i++)
                                b[i] = value[i];
                            v[col] = b;
                        }
                    }
                }
                data ~= v;
            }
        }

    	override ddbc.core.ResultSet executeQuery(string query) {
    		//throw new SQLException("Not implemented");
    		checkClosed();
    		lock();
    		scope(exit) unlock();

            trace(query);

            startStatement(query);
            scope (exit)
                endStatement();
    		PGresult * res = PQexec(conn.getConnection(), std.string.toStringz(query));
    		conn.checkResult(res !is null, res, "Failed to execute statement " ~ query ~ ": " ~ getError());
    		scope(exit) PQclear(res); // also when the statement failed (#249)
    		auto status = PQresultStatus(res);
    		conn.checkResult(status == PGRES_TUPLES_OK, res, getError());

    //		cmd = new Command(conn.getConnection(), query);
    //		rs = cmd.execSQLResult();
            auto metadata = createMetadata(res);
            int rows = PQntuples(res);
            int fieldCount = PQnfields(res);
            Variant[][] data;
            Duration[][] fractions;
            fillData(res, data, fractions);
            resultSet = new PGSQLResultSet(this, data, metadata, fractions);
    		return resultSet;
    	}

    	string getError() {
    		return copyCString(PQerrorMessage(conn.getConnection()));
    	}

    	override int executeUpdate(string query) {
    		Variant dummy;
    		return executeUpdate(query, dummy);
    	}

        /// The value of a one-row, one-column result (`RETURNING id`): a `long` when it is an integer, else its text.
        void readInsertId(PGresult * res, ref Variant insertId) {
            int rows = PQntuples(res);
            int fieldCount = PQnfields(res);
            if (rows == 1 && fieldCount == 1 && !PQgetisnull(res, 0, 0)) {
                int len = PQgetlength(res, 0, 0);
                const ubyte * value = PQgetvalue(res, 0, 0);
                string s = copyCString(value, len);
                try
                    insertId = s.to!long;
                catch (ConvException)
                    insertId = s; // a non-integer key (uuid, text), or any other single value (#249)
            }
        }

    	override int executeUpdate(string query, out Variant insertId) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();

            trace(query);

            startStatement(query);
            scope (exit)
                endStatement();
    		PGresult * res = PQexec(conn.getConnection(), std.string.toStringz(query));
    		conn.checkResult(res !is null, res, "Failed to execute statement " ~ query ~ ": " ~ getError());
    		scope(exit) PQclear(res); // also when the statement failed (#249)
    		auto status = PQresultStatus(res);
    		conn.checkResult(status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK, res, getError());

    		string rowsAffected = copyCString(PQcmdTuples(res));

            readInsertId(res, insertId);
//    		auto lastid = PQoidValue(res);
//            writeln("lastId = " ~ to!string(lastid));
            int affected = rowsAffected.length > 0 ? to!int(rowsAffected) : 0;
//    		insertId = Variant(cast(long)lastid);
    		return affected;
    	}

    	override void close() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		closeResultSet();
    		closed = true;
            conn.onStatementClosed(this);
    	}

    	void closeResultSet() {
    		//throw new SQLException("Not implemented");
    //		if (cmd == null) {
    //			return;
    //		}
    //		cmd.releaseStatement();
    //		delete cmd;
    //		cmd = null;
    //		if (resultSet !is null) {
    //			resultSet.onStatementClosed();
    //			resultSet = null;
    //		}
    	}
    }

    ulong preparedStatementIndex = 1;

    /++
    Turns the `?` placeholders of `query` into `$1`, `$2`, ... and counts them in
    `count`. A `?` in a string literal, a quoted identifier, a comment or a
    dollar-quoted string stays as it is (#234), and `??` stands for a literal `?`
    (the JSONB operators `?`, `?|` and `?&`), as in postgresql-native (#281). In
    a standard literal `'...'` only `''` escapes a quote and a backslash is an
    ordinary character (`standard_conforming_strings`, on by default since
    PostgreSQL 9.1); in an escape string `E'...'` a backslash escapes the next
    character. With `standardStrings` false (the setting off), a backslash
    escapes the next character in every literal.
    +/
    package string pgsqlConvertParams(string query, out int count, bool standardStrings = true) @safe pure
    {
        import std.array : appender;

        static bool identifierChar(char c) @safe pure nothrow @nogc
        {
            return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c >= 0x80;
        }

        // the index after the quoted text that starts at `start` (the opening quote), or the end of `query`
        static size_t quotedEnd(string query, size_t start, char quote, bool backslashEscapes) @safe pure nothrow @nogc
        {
            size_t i = start + 1;
            while (i < query.length)
            {
                if (backslashEscapes && query[i] == '\\')
                    i += 2;
                else if (query[i] == quote)
                {
                    if (i + 1 < query.length && query[i + 1] == quote)
                        i += 2; // a doubled quote
                    else
                        return i + 1;
                }
                else
                    i++;
            }
            return query.length;
        }

        auto res = appender!string;
        size_t copied; // query[0 .. copied] is in res
        size_t i;
        while (i < query.length)
        {
            const c = query[i];
            if (c == '?')
            {
                res ~= query[copied .. i];
                if (i + 1 < query.length && query[i + 1] == '?')
                {
                    res ~= "?"; // ?? is a literal ? (#281)
                    i += 2;
                }
                else
                {
                    res ~= "$" ~ to!string(++count);
                    i++;
                }
                copied = i;
            }
            else if (c == '\'' || c == '"')
            {
                // E'...' (an E that doesn't end an identifier, which may contain $)
                const escapes = c == '\'' && (!standardStrings || (i > 0 && (query[i - 1] == 'E' || query[i - 1] == 'e')
                    && (i < 2 || !(identifierChar(query[i - 2]) || query[i - 2] == '$'))));
                i = quotedEnd(query, i, c, escapes);
            }
            else if (c == '-' && i + 1 < query.length && query[i + 1] == '-')
            {
                while (i < query.length && query[i] != '\n')
                    i++;
            }
            else if (c == '/' && i + 1 < query.length && query[i + 1] == '*')
            {
                size_t end = i + 2;
                int depth = 1; // block comments nest in PostgreSQL
                while (end < query.length && depth > 0)
                {
                    if (query[end] == '/' && end + 1 < query.length && query[end + 1] == '*')
                    {
                        depth++;
                        end += 2;
                    }
                    else if (query[end] == '*' && end + 1 < query.length && query[end + 1] == '/')
                    {
                        depth--;
                        end += 2;
                    }
                    else
                        end++;
                }
                i = end;
            }
            else if (c == '$' && (i == 0 || !identifierChar(query[i - 1])))
            {
                // $tag$ ... $tag$ (the tag empty or an identifier); $1 is a parameter, left alone
                size_t t = i + 1;
                while (t < query.length && identifierChar(query[t]) && !(t == i + 1 && query[t] >= '0' && query[t] <= '9'))
                    t++;
                if (t < query.length && query[t] == '$')
                {
                    const tag = query[i .. t + 1];
                    size_t end = t + 1;
                    while (end < query.length && !(end + tag.length <= query.length && query[end .. end + tag.length] == tag))
                        end++;
                    i = end + tag.length <= query.length ? end + tag.length : query.length;
                }
                else
                    i++;
            }
            else
                i++;
        }
        if (copied == 0)
            return query;
        res ~= query[copied .. $];
        return res.data;
    }

    ///
    @safe pure unittest
    {
        int n;
        assert(pgsqlConvertParams("SELECT * FROM t WHERE a = ? AND b = ?", n) == "SELECT * FROM t WHERE a = $1 AND b = $2" && n == 2);
        // a standard literal ending in a backslash, and an escape string ending in an escaped backslash (#234)
        assert(pgsqlConvertParams(`SELECT * FROM t WHERE a = 'C:\' AND b = ?`, n) == `SELECT * FROM t WHERE a = 'C:\' AND b = $1` && n == 1);
        assert(pgsqlConvertParams(`SELECT * FROM t WHERE a = E'C:\\' AND b = ?`, n) == `SELECT * FROM t WHERE a = E'C:\\' AND b = $1` && n == 1);
        // escaped quotes: '' in a literal, \' in an escape string; a ? inside stays
        assert(pgsqlConvertParams(`SELECT 'it''s ?', E'it\'s ?', ?`, n) == `SELECT 'it''s ?', E'it\'s ?', $1` && n == 1);
        // an identifier ending in e before a quote is no escape string prefix
        assert(pgsqlConvertParams(`SELECT name'a\' , ?`, n) == `SELECT name'a\' , $1` && n == 1);
        // quoted identifiers, comments (nested), dollar quotes
        assert(pgsqlConvertParams("SELECT \"a?\", ? -- ?\n, ? /* ? /* ? */ ? */ , $$?$$, $q$ ? $q$, ?", n)
                == "SELECT \"a?\", $1 -- ?\n, $2 /* ? /* ? */ ? */ , $$?$$, $q$ ? $q$, $3" && n == 3);
        // an identifier ending in $e before a quote is no escape string prefix either
        assert(pgsqlConvertParams(`SELECT a$e'x\' , ?`, n) == `SELECT a$e'x\' , $1` && n == 1);
        // standard_conforming_strings off: a backslash escapes in every literal
        assert(pgsqlConvertParams(`SELECT 'it\'s ?' || ?`, n, false) == `SELECT 'it\'s ?' || $1` && n == 1);
        assert(pgsqlConvertParams(`SELECT 'it\'s ?' || ?`, n) != `SELECT 'it\'s ?' || $1`); // on: the literal ends at \'
        // ?? is a literal ? (JSONB operators, #281); ??? is one, then a placeholder
        assert(pgsqlConvertParams("SELECT data ?? 'k', data ??| ?, data ??& ? FROM t WHERE id = ?", n)
                == "SELECT data ? 'k', data ?| $1, data ?& $2 FROM t WHERE id = $3" && n == 3);
        assert(pgsqlConvertParams("SELECT ???", n) == "SELECT ?$1" && n == 1);
        assert(pgsqlConvertParams("SELECT '??', \"??\" -- ??", n) == "SELECT '??', \"??\" -- ??" && n == 0);
        assert(pgsqlConvertParams("SELECT data ?? 'k'", n) == "SELECT data ? 'k'" && n == 0);
        // no placeholder: the same string
        assert(pgsqlConvertParams("SELECT 1", n) == "SELECT 1" && n == 0);
    }

    class PGSQLPreparedStatement : PGSQLStatement, PreparedStatement {
    	string query;
    	int paramCount;
    	ResultSetMetaData metadata;
    	ParameterMetaData paramMetadata;
        string stmtName;
        bool[] paramIsSet;
        string[] paramValue;
        //PGresult * rs;

        string convertParams(string query) {
            // a session with standard_conforming_strings off reads backslashes as escapes in every literal
            const scs = PQparameterStatus(conn.getConnection(), "standard_conforming_strings");
            const standardStrings = scs is null || fromStringz(scs) != "off";
            int count;
            const res = pgsqlConvertParams(query, count, standardStrings);
            paramCount = count;
            return res;
        }

    	this(PGSQLConnection conn, string query) {
    		super(conn);
            query = convertParams(query);
            this.query = query;
            paramMetadata = createParameterMetadata(paramCount);
            stmtName = "ddbcstmt" ~ to!string(preparedStatementIndex);
            paramIsSet = new bool[paramCount];
            paramValue = new string[paramCount];
//            rs = PQprepare(conn.getConnection(),
//                                toStringz(stmtName),
//                                toStringz(query),
//                                paramCount,
//                                null);
//            enforce!SQLException(rs !is null, "Error while preparing statement " ~ query);
//            auto status = PQresultStatus(rs);
            //writeln("prepare paramCount = " ~ to!string(paramCount));
//            enforce!SQLException(status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK, "Error while preparing statement " ~ query ~ " : " ~ getError(rs));
//            metadata = createMetadata(rs);
            //scope(exit) PQclear(rs);
        }
        string getError(PGresult * res) {
            return copyCString(PQresultErrorMessage(res));
        }
    	void checkIndex(int index) {
    		if (index < 1 || index > paramCount)
    			throw new SQLException("Parameter index " ~ to!string(index) ~ " is out of range");
    	}
        void checkParams() {
            foreach(i, b; paramIsSet)
                enforce!SQLException(b, "Parameter " ~ to!string(i) ~ " is not set");
        }
    	void setParam(int index, string value) {
    		checkIndex(index);
    		paramValue[index - 1] = value;
            paramIsSet[index - 1] = true;
    	}

        PGresult * exec() {
            checkParams();
            startStatement(query);
            scope (exit)
                endStatement();
            const (char) * [] values = new const(char)*[paramCount];
            int[] lengths = new int[paramCount];
            int[] formats = new int[paramCount];
            for (int i=0; i<paramCount; i++) {
                if (paramValue[i] is null)
                    values[i] = null;
                else
                    values[i] = toStringz(paramValue[i]);
                lengths[i] = cast(int)paramValue[i].length;
            }
//            PGresult * res = PQexecPrepared(conn.getConnection(),
//                                            toStringz(stmtName),
//                                            paramCount,
//                                            cast(const char * *)values.ptr,
//                                            cast(const int *)lengths.ptr,
//                                            cast(const int *)formats.ptr,
//                                            0);
            PGresult * res = PQexecParams(conn.getConnection(),
                                 cast(const char *)toStringz(query),
                                 paramCount,
                                 null,
                                 cast(const (ubyte *) *)values.ptr,
                                 cast(const int *)lengths.ptr,
                                 cast(const int *)formats.ptr,
                                 0);
            // Executing a statement will return null for serious errors like being out of memory or
            // being unable to send the query to the server. For other errors, a non-null result is
            // returned, and the status should be looked up.
            // See https://www.postgresql.org/docs/current/libpq-exec.html#LIBPQ-PQEXEC
            conn.checkResult(res !is null, res, "Error while executing prepared statement " ~ query ~ ": "
                    ~ conn.errorMessage());
            scope(failure) PQclear(res); // the caller frees it after a success (#249)
            conn.checkResult(
                    PQresultStatus(res) != PGRES_FATAL_ERROR, res,
                    "Fatal error executing prepared statement " ~ query ~ ": " ~ copyCString(PQresultErrorMessage(res)));
            metadata = createMetadata(res);
            return res;
        }

    public:

		// prepared statements are DialectAware
        override DialectType getDialectType() {
            return conn.getDialectType();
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
    		//throw new SQLException("Not implemented");
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		return paramMetadata;
    	}

    	override int executeUpdate() {
            Variant dummy;
            return executeUpdate(dummy);
    	}

    	override int executeUpdate(out Variant insertId) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
            PGresult * res = exec();
            scope(exit) PQclear(res);
            auto status = PQresultStatus(res);
            conn.checkResult(status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK, res, getError(res));

            string rowsAffected = copyCString(PQcmdTuples(res));
            //auto lastid = PQoidValue(res);
            readInsertId(res, insertId);
            //writeln("lastId = " ~ to!string(lastid));
            int affected = rowsAffected.length > 0 ? to!int(rowsAffected) : 0;
            //insertId = Variant(cast(long)lastid);
            return affected;
        }

    	override ddbc.core.ResultSet executeQuery() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();

            trace(this.query);

            PGresult * res = exec();
            scope(exit) PQclear(res);
            enforce!SQLException(PQresultStatus(res) == PGRES_TUPLES_OK, "The statement gives no rows: " ~ query ~ ": "
                    ~ copyCString(PQresultErrorMessage(res)));
            int rows = PQntuples(res);
            int fieldCount = PQnfields(res);
            Variant[][] data;
            Duration[][] fractions;
            fillData(res, data, fractions);
            resultSet = new PGSQLResultSet(this, data, metadata, fractions);
            return resultSet;
        }

    	override void clearParameters() {
    		throw new SQLException("Not implemented");
    //		checkClosed();
    //		lock();
    //		scope(exit) unlock();
    //		for (int i = 1; i <= paramCount; i++)
    //			setNull(i);
    	}

    	override void setFloat(int parameterIndex, float x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }
    	override void setDouble(int parameterIndex, double x){
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }
    	override void setBoolean(int parameterIndex, bool x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, x ? "true" : "false");
        }
    	override void setLong(int parameterIndex, long x) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
    	}

        override void setUlong(int parameterIndex, ulong x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setInt(int parameterIndex, int x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setUint(int parameterIndex, uint x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setShort(int parameterIndex, short x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setUshort(int parameterIndex, ushort x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setByte(int parameterIndex, byte x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, to!string(x));
        }

        override void setUbyte(int parameterIndex, ubyte x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            checkIndex(parameterIndex);
            setParam(parameterIndex, to!string(x));
        }

        override void setBytes(int parameterIndex, byte[] x) {
            setString(parameterIndex, bytesToBytea(x));
        }
    	override void setUbytes(int parameterIndex, ubyte[] x) {
            setString(parameterIndex, ubytesToBytea(x));
        }
    	/// Sent as text (`Decimal.toFixedString`); the server converts it to the column type.
    	override void setDecimal(int parameterIndex, Decimal x) {
    	    setString(parameterIndex, x.toFixedString());
    	}
    	override void setString(int parameterIndex, string x) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, x);
        }
        override void setSysTime(int parameterIndex, SysTime x) {
            setString(parameterIndex, x.toISOString());
        }

    	override void setDateTime(int parameterIndex, DateTime x) {
            setString(parameterIndex, x.toISOString());
        }
    	override void setDate(int parameterIndex, Date x) {
            setString(parameterIndex, x.toISOString());
        }
    	override void setTime(int parameterIndex, TimeOfDay x) {
            setString(parameterIndex, x.toISOString());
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
            checkClosed();
            lock();
            scope(exit) unlock();
            if (x.convertsTo!DateTime)
                setDateTime(parameterIndex, x.get!DateTime);
            else if (x.convertsTo!Date)
                setDate(parameterIndex, x.get!Date);
            else if (x.convertsTo!TimeOfDay)
                setTime(parameterIndex, x.get!TimeOfDay);
            else if (x.convertsTo!(byte[]))
                setBytes(parameterIndex, x.get!(byte[]));
            else if (x.convertsTo!(ubyte[]))
                setUbytes(parameterIndex, x.get!(ubyte[]));
            else
                setParam(parameterIndex, x.toString());
        }

        override void setNull(int parameterIndex) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, null);
        }

        override void setNull(int parameterIndex, int sqlType) {
            checkClosed();
            lock();
            scope(exit) unlock();
            setParam(parameterIndex, null);
        }

        override string toString() {
            return this.query;
        }
    }

    class PGSQLResultSet : ResultSetImpl {
    	private PGSQLStatement stmt;
        private Variant[][] data;
        private Duration[][] fractions; // [col][row]: of timestamp values (#228); null for other columns
    	ResultSetMetaData metadata;
    	private bool closed;
    	private int currentRowIndex;
    	private int rowCount;
    	private int[string] columnMap;
    	private bool lastIsNull;
    	private int columnCount;

    	Variant getValue(int columnIndex) {
    		checkClosed();
    		enforce!SQLException(columnIndex >= 1 && columnIndex <= columnCount, "Column index out of bounds: " ~ to!string(columnIndex));
    		enforce!SQLException(currentRowIndex >= 0 && currentRowIndex < rowCount, "No current row in result set");
    		Variant res = data[currentRowIndex][columnIndex - 1];
            lastIsNull = storedNull(res);
    		return res;
    	}

        // a NULL is stored as Variant(null); an empty string or bytea equals null too, so compare the type (#239)
        static bool storedNull(ref Variant v) {
            return !v.hasValue || v.type == typeid(typeof(null));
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

    	this(PGSQLStatement stmt, Variant[][] data, ResultSetMetaData metadata, Duration[][] fractions = null) {
    		this.stmt = stmt;
    		this.data = data;
    		this.fractions = fractions;
    		this.metadata = metadata;
    		closed = false;
    		rowCount = cast(int)data.length;
    		currentRowIndex = -1;
    		columnCount = metadata.getColumnCount();
            for (int i=0; i<columnCount; i++) {
                columnMap[metadata.getColumnName(i + 1)] = i;
            }
            //writeln("created result set: " ~ to!string(rowCount) ~ " rows, " ~ to!string(columnCount) ~ " cols");
        }

    	void onStatementClosed() {
    		closed = true;
    	}

        // ResultSet interface implementation

    	//Retrieves the number, types and properties of this ResultSet object's columns
    	override ResultSetMetaData getMetaData() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		return metadata;
    	}

    	/// Closing twice does nothing, as in JDBC (pods' ranges and their copies close the same result, #220).
    	override void close() {
    		if (closed)
    			return;
    		lock();
    		scope(exit) unlock();
    		stmt.closeResultSet();
    		closed = true;
    	}
    	override bool first() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		currentRowIndex = 0;
    		return currentRowIndex >= 0 && currentRowIndex < rowCount;
    	}
    	override bool isFirst() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		return rowCount > 0 && currentRowIndex == 0;
    	}
    	override bool isLast() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		return rowCount > 0 && currentRowIndex == rowCount - 1;
    	}
    	override bool next() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		if (currentRowIndex + 1 >= rowCount)
    			return false;
    		currentRowIndex++;
    		return true;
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

    	override bool getBoolean(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return false;
    		if (v.convertsTo!(bool))
    			return v.get!(bool);
    		if (v.convertsTo!(int))
    			return v.get!(int) != 0;
    		if (v.convertsTo!(long))
    			return v.get!(long) != 0;
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to boolean");
    	}
    	override ubyte getUbyte(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(ubyte))
    			return v.get!(ubyte);
    		if (v.convertsTo!(long))
    			return to!ubyte(v.get!(long));
    		if (v.type == typeid(string))
    			return parseText!ubyte(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to ubyte");
    	}
    	override byte getByte(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(byte))
    			return v.get!(byte);
    		if (v.convertsTo!(long))
    			return to!byte(v.get!(long));
    		if (v.type == typeid(string))
    			return parseText!byte(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to byte");
    	}
    	override short getShort(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(short))
    			return v.get!(short);
    		if (v.convertsTo!(long))
    			return to!short(v.get!(long));
    		if (v.type == typeid(string))
    			return parseText!short(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to short");
    	}
    	override ushort getUshort(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(ushort))
    			return v.get!(ushort);
    		if (v.convertsTo!(long))
    			return to!ushort(v.get!(long));
    		if (v.type == typeid(string))
    			return parseText!ushort(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to ushort");
    	}
    	override int getInt(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(int))
    			return v.get!(int);
    		if (v.convertsTo!(long))
    			return to!int(v.get!(long));
    		if (v.type == typeid(string))
    			return parseText!int(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to int");
    	}
    	override uint getUint(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(uint))
    			return v.get!(uint);
    		if (v.convertsTo!(ulong))
    			return to!uint(v.get!(ulong));
    		if (v.type == typeid(string))
    			return parseText!uint(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to uint");
    	}
    	override long getLong(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(long))
    			return v.get!(long);
    		if (v.type == typeid(string))
    			return parseText!long(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to long");
    	}
    	override ulong getUlong(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(ulong))
    			return v.get!(ulong);
    		if (v.type == typeid(string))
    			return parseText!ulong(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to ulong");
    	}
    	override double getDouble(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(double))
    			return v.get!(double);
    		if (v.type == typeid(string))
    			return parseText!double(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to double");
    	}
    	override float getFloat(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return 0;
    		if (v.convertsTo!(float))
    			return v.get!(float);
    		if (v.type == typeid(string))
    			return parseText!float(v.get!string, columnIndex);
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to float");
    	}
    	override byte[] getBytes(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return null;
    		if (auto u = v.peek!(ubyte[])) // a bytea (#239)
    			return cast(byte[]) *u;
    		if (v.convertsTo!(byte[])) {
    			return v.get!(byte[]);
    		}
            return byteaToBytes(v.toString());
    	}
    	override ubyte[] getUbytes(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return null;
    		if (v.convertsTo!(ubyte[])) {
    			return v.get!(ubyte[]);
    		}
            return byteaToUbytes(v.toString());
        }
    	override string getString(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return null;
//    		if (v.convertsTo!(ubyte[])) {
//    			// assume blob encoding is utf-8
//    			// TODO: check field encoding
//    			return decodeTextBlob(v.get!(ubyte[]));
//    		}
    		return v.toString();
    	}

        override SysTime getSysTime(int columnIndex) {
            checkClosed();
            lock();
            scope(exit) unlock();
            Variant v = getValue(columnIndex);
            if (lastIsNull)
                return SysTime.init; // NULL (#226)
            // timestamptz: in UTC, as the native driver returns it (its text is in the session's time zone, #228)
            if (auto st = v.peek!SysTime)
                return st.toUTC();
            // timestamp, read as DateTime: in UTC, with its fraction; date: midnight in UTC (#228)
            if (auto dt = v.peek!DateTime) {
                const col = columnIndex - 1;
                const fraction = col < fractions.length && fractions[col].length ? fractions[col][currentRowIndex]
                    : Duration.zero;
                return SysTime(*dt, fraction, UTC());
            }
            if (auto d = v.peek!Date)
                return SysTime(DateTime(*d), UTC());
            throw new SQLException("Cannot convert '" ~ v.toString() ~ "' to SysTime");
        }

    	override DateTime getDateTime(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return DateTime.init; // NULL (#226)
    		if (v.convertsTo!(DateTime)) {
    			return v.get!DateTime();
    		}
    		// timestamptz: in UTC, as the native driver reads it (its text is in the session's time zone, #228)
    		if (auto st = v.peek!SysTime)
    			return cast(DateTime) st.toUTC();
    		if (auto d = v.peek!Date)
    			return DateTime(*d); // midnight
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to DateTime. '" ~ v.toString() ~ "'");
    	}
    	override Date getDate(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return Date();
    		if (v.convertsTo!(Date)) {
    			return v.get!Date();
    		}
    		// the date of a timestamp; of a timestamptz in UTC (#228)
    		if (auto dt = v.peek!DateTime)
    			return dt.date;
    		if (auto st = v.peek!SysTime)
    			return (cast(DateTime) st.toUTC()).date;
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to Date. '" ~ v.toString() ~ "'");
    	}
    	override TimeOfDay getTime(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return TimeOfDay();
    		if (v.convertsTo!(TimeOfDay)) {
    			return v.get!TimeOfDay();
    		}
    		// the time of a timestamp; of a timestamptz in UTC (#228)
    		if (auto dt = v.peek!DateTime)
    			return dt.timeOfDay;
    		if (auto st = v.peek!SysTime)
    			return (cast(DateTime) st.toUTC()).timeOfDay;
    		throw new SQLException("Cannot convert field " ~ to!string(columnIndex) ~ " to TimeOfDay. '" ~ v.toString() ~ "'");
    	}

    	override Variant getVariant(int columnIndex) {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		Variant v = getValue(columnIndex);
    		if (lastIsNull)
    			return Variant(); // a NULL is an empty Variant, in every driver (#229)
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
    		enforce!SQLException(columnIndex >= 1 && columnIndex <= columnCount, "Column index out of bounds: " ~ to!string(columnIndex));
    		enforce!SQLException(currentRowIndex >= 0 && currentRowIndex < rowCount, "No current row in result set");
    		return storedNull(data[currentRowIndex][columnIndex - 1]);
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
    		if (currentRowIndex <0 || currentRowIndex >= rowCount)
    			return 0;
    		return currentRowIndex + 1;
    	}

    	//Retrieves the fetch size for this ResultSet object.
    	override ulong getFetchSize() {
    		checkClosed();
    		lock();
    		scope(exit) unlock();
    		return rowCount;
    	}
    }


    // sample URL:
    // mysql://localhost:3306/DatabaseName

    //String url = "jdbc:postgresql://localhost/test";
    //Properties props = new Properties();
    //props.setProperty("user","fred");
    //props.setProperty("password","secret");
    //props.setProperty("ssl","true");
    //Connection conn = DriverManager.getConnection(url, props);
    private __gshared static bool _pqIsLoaded = false; // only touched inside the synchronized block below (#269)
    class PGSQLDriver : Driver {
        this() {
            synchronized { // two threads creating their first driver load libpq once
                if (!_pqIsLoaded) {
                    DerelictPQ.load();
                    _pqIsLoaded = true;
                }
            }
        }
    	// helper function
    	public static string generateUrl(string host = "localhost", ushort port = 5432, string dbname = null) {
    		return "ddbc:postgresql://" ~ host ~ ":" ~ to!string(port) ~ "/" ~ dbname;
    	}
    	public static string[string] setUserAndPassword(string username, string password) {
    		string[string] params;
    		params["user"] = username;
    		params["password"] = password;
    		params["ssl"] = "true";
    		return params;
    	}
    	override ddbc.core.Connection connect(string url, string[string] params) {
            url = stripDdbcPrefix(url);
    		//writeln("PGSQLDriver.connect " ~ url);
    		return new PGSQLConnection(url, params);
    	}
    }

    shared static this() {
        // register PGSQLDriver
        import ddbc.common;
        DriverFactory.registerDriverFactory("postgresql", delegate() { return new PGSQLDriver(); });
    }

}
