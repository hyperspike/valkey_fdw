
/*-------------------------------------------------------------------------
 *
 *		  foreign-data wrapper for Valkey
 *
 * Copyright (c) 2011,2013 PostgreSQL Global Development Group
 *
 * This software is released under the PostgreSQL Licence
 *
 * Authors: Dave Page <dpage@pgadmin.org>
 *			Andrew Dunstan <andrew@dunslane.net>
 *			Dan Molik <dan@hyperspike.io>
 *
 * IDENTIFICATION
 *		  valkey_fdw/valkey_fdw.c
 *
 *-------------------------------------------------------------------------
 */

/* Debug mode */
/* #define DEBUG */

#include "postgres.h"

/* check that we are compiling for the right postgres version */
#if PG_VERSION_NUM < 170000 || PG_VERSION_NUM >= 200000
#error wrong Postgresql version, valkey_fdw supports 17, 18 and 19.
#endif


#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/time.h>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <valkey/valkey.h>
#include <valkey/cluster.h>
#include <valkey/tls.h>

#include "funcapi.h"
#include "access/reloptions.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_user_mapping.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#endif
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "lib/qunique.h"
#include "miscadmin.h"
#include "mb/pg_wchar.h"
#include "nodes/pathnodes.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "optimizer/appendinfo.h"
#include "optimizer/inherit.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "parser/parsetree.h"
#include "storage/fd.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

PG_MODULE_MAGIC;

#define PROCID_TEXTEQ 67

/*
 * Describes the valid options for objects that use this wrapper.
 */
struct ValkeyFdwOption
{
	const char *optname;
	Oid			optcontext;		/* Oid of catalog in which option may appear */
};

/*
 * Valid options for valkey_fdw.
 *
 */
static struct ValkeyFdwOption valid_options[] =
{

	/* Connection options */
	{"address", ForeignServerRelationId},
	{"port", ForeignServerRelationId},
	{"cluster", ForeignServerRelationId},
	{"tls", ForeignServerRelationId},
	{"tls_verify", ForeignServerRelationId},
	{"tls_server_name", ForeignServerRelationId},
	{"tls_ca_file", ForeignServerRelationId},
	{"tls_ca_dir", ForeignServerRelationId},
	{"tls_cert_file", ForeignServerRelationId},
	{"tls_key_file", ForeignServerRelationId},
	{"username", UserMappingRelationId},
	{"password", UserMappingRelationId},
	{"database", ForeignTableRelationId},

	/* table options */
	{"singleton_key", ForeignTableRelationId},
	{"tablekeyprefix", ForeignTableRelationId},
	{"tablekeyset", ForeignTableRelationId},
	{"tabletype", ForeignTableRelationId},

	/* Sentinel */
	{NULL, InvalidOid}
};

typedef enum
{
	PG_VALKEY_SCALAR_TABLE = 0,
	PG_VALKEY_HASH_TABLE,
	PG_VALKEY_LIST_TABLE,
	PG_VALKEY_SET_TABLE,
	PG_VALKEY_ZSET_TABLE
} valkey_table_type;

/* How much of the server's certificate to check */
typedef enum
{
	VALKEY_VERIFY_FULL = 0,		/* trusted CA, and issued to this host */
	VALKEY_VERIFY_CA,			/* trusted CA */
	VALKEY_VERIFY_NONE
} valkey_tls_verify;

typedef struct valkeyTableOptions
{
	char	   *address;
	int			port;
	bool		cluster;
	bool		tls;
	valkey_tls_verify tls_verify;
	char	   *tls_server_name;
	char	   *tls_ca_file;
	char	   *tls_ca_dir;
	char	   *tls_cert_file;
	char	   *tls_key_file;
	char	   *username;
	char	   *password;
	int			database;
	char	   *keyprefix;
	char	   *keyset;
	char	   *singleton_key;
	valkey_table_type table_type;
} valkeyTableOptions;

/*
 * A connection to a standalone server or to a cluster, whichever is set.
 *
 * libvalkey allocates with malloc, so this registers a callback on the memory
 * context it is created in to release everything if we error out.
 */
typedef struct ValkeyConn
{
	valkeyContext *context;
	valkeyClusterContext *cc;
	SSL_CTX    *ssl_ctx;
	valkey_tls_verify tls_verify;
	char	   *tls_server_name;
	valkeyReply *scan_reply;	/* reply a scan is currently reading from */
	MemoryContextCallback callback;
} ValkeyConn;

typedef struct
{
	char	   *svr_address;
} ValkeyFdwPlanState;

/*
 * FDW-specific information for ForeignScanState.fdw_state.
 */

typedef struct ValkeyFdwExecutionState
{
	AttInMetadata *attinmeta;
	ValkeyConn *conn;
	valkeyReply *rows;			/* array of rows or keys, part of scan_reply */
	long long	row;			/* next element of rows, -1 if finished */

	char	   *keyprefix;
	char	   *keyset;
	char	   *qual_value;
	char	   *singleton_key;
	valkey_table_type table_type;

	char		cursor[32];
	bool		scan_done;		/* rows is the last batch */
	List	   *nodes;			/* addresses of cluster nodes left to scan */

	bool		list_first;		/* list all keys before returning any */
	char	  **keys;			/* the keys, if so */
	size_t		nkeys;

	MemoryContext mctxt;
} ValkeyFdwExecutionState;

typedef struct ValkeyFdwModifyState
{
	ValkeyConn *conn;

	char	   *keyprefix;
	char	   *keyset;
	char	   *singleton_key;
	Relation	rel;
	valkey_table_type table_type;
	List	   *target_attrs;
	int		   *targetDims;
	int			p_nums;
	int			keyAttno;
	Oid			array_elem_type;
	FmgrInfo   *p_flinfo;
} ValkeyFdwModifyState;

/* valkey default is 10 - let's fetch 1000 at a time */
#define COUNT " COUNT 1000"

/*
 * SQL functions
 */
extern Datum valkey_fdw_handler(PG_FUNCTION_ARGS);
extern Datum valkey_fdw_validator(PG_FUNCTION_ARGS);

PG_FUNCTION_INFO_V1(valkey_fdw_handler);
PG_FUNCTION_INFO_V1(valkey_fdw_validator);

/*
 * FDW callback routines
 */
static void valkeyGetForeignRelSize(PlannerInfo *root,
					   RelOptInfo *baserel,
					   Oid foreigntableid);
static void valkeyGetForeignPaths(PlannerInfo *root,
					 RelOptInfo *baserel,
					 Oid foreigntableid);
static ForeignScan *valkeyGetForeignPlan(PlannerInfo *root,
					RelOptInfo *baserel,
					Oid foreigntableid,
					ForeignPath *best_path,
					List *tlist,
					List *scan_clauses,
					Plan *outer_plan);

static void valkeyExplainForeignScan(ForeignScanState *node, ExplainState *es);
static void valkeyBeginForeignScan(ForeignScanState *node, int eflags);
static TupleTableSlot *valkeyIterateForeignScan(ForeignScanState *node);
static inline TupleTableSlot *valkeyIterateForeignScanMulti(ForeignScanState *node);
static inline TupleTableSlot *valkeyIterateForeignScanSingleton(ForeignScanState *node);
static void valkeyReScanForeignScan(ForeignScanState *node);
static void valkeyEndForeignScan(ForeignScanState *node);

static List *valkeyPlanForeignModify(PlannerInfo *root,
					   ModifyTable *plan,
					   Index resultRelation,
					   int subplan_index);

static void valkeyBeginForeignModify(ModifyTableState *mtstate,
						ResultRelInfo *rinfo,
						List *fdw_private,
						int subplan_index,
						int eflags);

static TupleTableSlot *valkeyExecForeignInsert(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot);
static void valkeyEndForeignModify(EState *estate,
					  ResultRelInfo *rinfo);
static void valkeyAddForeignUpdateTargets(PlannerInfo *root,
										 Index rtindex,
										 RangeTblEntry *target_rte,
										 Relation target_relation);
static TupleTableSlot *valkeyExecForeignDelete(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot);
static TupleTableSlot *valkeyExecForeignUpdate(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot);

/*
 * Helper functions
 */
static bool valkeyIsValidOption(const char *option, Oid context);
static int	valkeyGetIntOption(DefElem *def, int min, int max);
static valkey_tls_verify valkeyGetTLSVerify(DefElem *def);
static void valkeyGetOptions(Oid foreigntableid, valkeyTableOptions *options);
static void valkeyGetQual(Node *node, TupleDesc tupdesc, char **key,
						 char **value, bool *pushdown);
static char *process_valkey_array(valkeyReply *reply, valkey_table_type type);
static void valkeyStartScan(ValkeyFdwExecutionState *festate);
static void valkeyListKeys(ValkeyFdwExecutionState *festate);
static void valkeyFetchKeys(ValkeyFdwExecutionState *festate);

static void valkeyDisconnect(void *arg);
static ValkeyConn *valkeyOpen(valkeyTableOptions *options);
static const char *valkeyConnError(ValkeyConn *conn);
static valkeyReply *valkeyExec(ValkeyConn *conn, const char *format,...);
static valkeyReply *valkeyExecChecked(ValkeyConn *conn, const char *message,
									  const char *arg, const char *format,...);
static void check_reply(valkeyReply *reply, ValkeyConn *conn, int error_code,
						const char *message, const char *arg);
static long long valkeyCountKeys(ValkeyConn *conn, const char *keyset);
static void valkeyRenameKey(ValkeyConn *conn, char *oldkey, char *newkey);

/*
 * Name we will use for the junk attribute that holds the valkey key
 * for update and delete operations.
 */
#define VALKEYMODKEYNAME "__valkey_mod_key_name"

/*
 * Foreign-data wrapper handler function: return a struct with pointers
 * to my callback routines.
 */
Datum
valkey_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *fdwroutine = makeNode(FdwRoutine);

#ifdef DEBUG
	elog(NOTICE, "valkey_fdw_handler");
#endif

	fdwroutine->GetForeignRelSize = valkeyGetForeignRelSize;
	fdwroutine->GetForeignPaths = valkeyGetForeignPaths;
	fdwroutine->GetForeignPlan = valkeyGetForeignPlan;
	/* can't ANALYSE valkey */
	fdwroutine->AnalyzeForeignTable = NULL;
	fdwroutine->ExplainForeignScan = valkeyExplainForeignScan;
	fdwroutine->BeginForeignScan = valkeyBeginForeignScan;
	fdwroutine->IterateForeignScan = valkeyIterateForeignScan;
	fdwroutine->ReScanForeignScan = valkeyReScanForeignScan;
	fdwroutine->EndForeignScan = valkeyEndForeignScan;

	fdwroutine->PlanForeignModify = valkeyPlanForeignModify;		/* I U D */
	fdwroutine->BeginForeignModify = valkeyBeginForeignModify;	/* I U D */
	fdwroutine->ExecForeignInsert = valkeyExecForeignInsert;		/* I */
	fdwroutine->EndForeignModify = valkeyEndForeignModify;		/* I U D */

	fdwroutine->ExecForeignUpdate = valkeyExecForeignUpdate;		/* U */
	fdwroutine->ExecForeignDelete = valkeyExecForeignDelete;		/* D */
	fdwroutine->AddForeignUpdateTargets = valkeyAddForeignUpdateTargets; /* U D */

	PG_RETURN_POINTER(fdwroutine);
}

/*
 * Validate the generic options given to a FOREIGN DATA WRAPPER, SERVER,
 * USER MAPPING or FOREIGN TABLE that uses file_fdw.
 *
 * Raise an ERROR if the option or its value is considered invalid.
 */
Datum
valkey_fdw_validator(PG_FUNCTION_ARGS)
{
	List	   *options_list = untransformRelOptions(PG_GETARG_DATUM(0));
	Oid			catalog = PG_GETARG_OID(1);
	char	   *svr_address = NULL;
	int			svr_port = 0;
	bool		svr_cluster = false;
	bool		svr_tls = false;
	char	   *tls_option = NULL;
	bool		tls_cert = false;
	bool		tls_key = false;
	char	   *svr_username = NULL;
	char	   *svr_password = NULL;
	int			svr_database = 0;
	valkey_table_type tabletype = PG_VALKEY_SCALAR_TABLE;
	char	   *tablekeyprefix = NULL;
	char	   *tablekeyset = NULL;
	char	   *singletonkey = NULL;
	ListCell   *cell;

#ifdef DEBUG
	elog(NOTICE, "valkey_fdw_validator");
#endif

	/*
	 * Check that only options supported by valkey_fdw, and allowed for the
	 * current object type, are given.
	 */
	foreach(cell, options_list)
	{
		DefElem    *def = (DefElem *) lfirst(cell);

		if (!valkeyIsValidOption(def->defname, catalog))
		{
			struct ValkeyFdwOption *opt;
			StringInfoData buf;

			/*
			 * Unknown option specified, complain about it. Provide a hint
			 * with list of valid options for the object.
			 */
			initStringInfo(&buf);
			for (opt = valid_options; opt->optname; opt++)
			{
				if (catalog == opt->optcontext)
					appendStringInfo(&buf, "%s%s", (buf.len > 0) ? ", " : "",
									 opt->optname);
			}

			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("invalid option \"%s\"", def->defname),
					 errhint("Valid options in this context are: %s",
							 buf.len ? buf.data : "<none>")
					 ));
		}

		if (strcmp(def->defname, "address") == 0)
		{
			if (svr_address)
				ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
								errmsg("conflicting or redundant options: "
									   "address (%s)", defGetString(def))
								));

			svr_address = defGetString(def);
		}
		else if (strcmp(def->defname, "port") == 0)
		{
			if (svr_port)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: port (%s)",
								defGetString(def))
						 ));

			svr_port = valkeyGetIntOption(def, 1, 65535);
		}
		else if (strcmp(def->defname, "cluster") == 0)
			svr_cluster = defGetBoolean(def);
		else if (strcmp(def->defname, "tls") == 0)
			svr_tls = defGetBoolean(def);
		else if (strncmp(def->defname, "tls_", 4) == 0)
		{
			tls_option = def->defname;

			if (strcmp(def->defname, "tls_verify") == 0)
				(void) valkeyGetTLSVerify(def);
			else if (strcmp(def->defname, "tls_server_name") != 0)
			{
				/*
				 * The others name files that are read with the privileges of
				 * the operating system user running the server.
				 */
				if (!superuser())
					ereport(ERROR,
							(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
							 errmsg("permission denied to set option \"%s\"",
									def->defname),
							 errdetail("Only superusers may set options that name files on the server.")));

				if (strcmp(def->defname, "tls_cert_file") == 0)
					tls_cert = true;
				else if (strcmp(def->defname, "tls_key_file") == 0)
					tls_key = true;
			}
		}
		else if (strcmp(def->defname, "username") == 0)
			svr_username = defGetString(def);
		else if (strcmp(def->defname, "password") == 0)
		{
			if (svr_password)
				ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: password")
								));

			svr_password = defGetString(def);
		}
		else if (strcmp(def->defname, "database") == 0)
		{
			if (svr_database)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: database "
								"(%s)", defGetString(def))
						 ));

			svr_database = valkeyGetIntOption(def, 0, PG_INT32_MAX);
		}
		else if (strcmp(def->defname, "singleton_key") == 0)
		{
			if (tablekeyset)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting options: tablekeyset(%s) and "
								"singleton_key (%s)", tablekeyset,
								defGetString(def))
						 ));
			if (tablekeyprefix)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting options: tablekeyprefix(%s) and "
								"singleton_key (%s)", tablekeyprefix,
								defGetString(def))
						 ));
			if (singletonkey)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: "
								"singleton_key (%s)", defGetString(def))
						 ));

			singletonkey = defGetString(def);
		}
		else if (strcmp(def->defname, "tablekeyprefix") == 0)
		{
			if (tablekeyset)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting options: tablekeyset(%s) and "
								"tablekeyprefix (%s)", tablekeyset,
								defGetString(def))
						 ));
			if (singletonkey)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting options: singleton_key(%s) and "
								"tablekeyprefix (%s)", singletonkey,
								defGetString(def))
						 ));
			if (tablekeyprefix)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: "
								"tablekeyprefix (%s)", defGetString(def))
						 ));

			tablekeyprefix = defGetString(def);
		}
		else if (strcmp(def->defname, "tablekeyset") == 0)
		{
			if (tablekeyprefix)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
					   errmsg("conflicting options: tablekeyprefix (%s) and "
							  "tablekeyset (%s)", tablekeyprefix,
							  defGetString(def))
						 ));
			if (singletonkey)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting options: singleton_key(%s) and "
								"tablekeyset (%s)", singletonkey,
								defGetString(def))
						 ));
			if (tablekeyset)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: "
								"tablekeyset (%s)", defGetString(def))
						 ));

			tablekeyset = defGetString(def);
		}
		else if (strcmp(def->defname, "tabletype") == 0)
		{
			char	   *typeval = defGetString(def);

			if (tabletype)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options: tabletype "
								"(%s)", typeval)));
			if (strcmp(typeval, "hash") == 0)
				tabletype = PG_VALKEY_HASH_TABLE;
			else if (strcmp(typeval, "list") == 0)
				tabletype = PG_VALKEY_LIST_TABLE;
			else if (strcmp(typeval, "set") == 0)
				tabletype = PG_VALKEY_SET_TABLE;
			else if (strcmp(typeval, "zset") == 0)
				tabletype = PG_VALKEY_ZSET_TABLE;
			else
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("invalid tabletype (%s) - must be hash, "
								"list, set or zset", typeval)));
		}
	}

	/* Now the checks that involve several options */
	if (tls_option && !svr_tls)
		ereport(ERROR,
				(errcode(ERRCODE_SYNTAX_ERROR),
				 errmsg("option \"%s\" requires \"tls\" to be enabled",
						tls_option)));
	if (tls_cert != tls_key)
		ereport(ERROR,
				(errcode(ERRCODE_SYNTAX_ERROR),
				 errmsg("options \"tls_cert_file\" and \"tls_key_file\" must be set together")));
	if (svr_address && strchr(svr_address, ',') && !svr_cluster)
		ereport(ERROR,
				(errcode(ERRCODE_SYNTAX_ERROR),
				 errmsg("multiple addresses require \"cluster\" to be enabled")));
	if (svr_username && !svr_password)
		ereport(ERROR,
				(errcode(ERRCODE_SYNTAX_ERROR),
				 errmsg("option \"username\" requires \"password\" to be set")));

	PG_RETURN_VOID();
}

static int
valkeyGetIntOption(DefElem *def, int min, int max)
{
	char	   *value = defGetString(def);
	char	   *end;
	long		result;

	errno = 0;
	result = strtol(value, &end, 10);
	if (errno != 0 || end == value || *end != '\0' ||
		result < min || result > max)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
				 errmsg("invalid value for option \"%s\": \"%s\"",
						def->defname, value)));

	return (int) result;
}

static valkey_tls_verify
valkeyGetTLSVerify(DefElem *def)
{
	char	   *value = defGetString(def);

	if (strcmp(value, "full") == 0)
		return VALKEY_VERIFY_FULL;
	if (strcmp(value, "ca") == 0)
		return VALKEY_VERIFY_CA;
	if (strcmp(value, "none") == 0)
		return VALKEY_VERIFY_NONE;

	ereport(ERROR,
			(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
			 errmsg("invalid tls_verify (%s) - must be full, ca or none",
					value)));
	return VALKEY_VERIFY_FULL;	/* keep compiler quiet */
}


/*
 * Check if the provided option is one of the valid options.
 * context is the Oid of the catalog holding the object the option is for.
 */
static bool
valkeyIsValidOption(const char *option, Oid context)
{
	struct ValkeyFdwOption *opt;

#ifdef DEBUG
	elog(NOTICE, "valkeyIsValidOption");
#endif

	for (opt = valid_options; opt->optname; opt++)
	{
		if (context == opt->optcontext && strcmp(opt->optname, option) == 0)
			return true;
	}
	return false;
}

/*
 * Fetch the options for a valkey_fdw foreign table.
 */
static void
valkeyGetOptions(Oid foreigntableid, valkeyTableOptions *table_options)
{
	ForeignTable *table;
	ForeignServer *server;
	UserMapping *mapping;
	List	   *options;
	ListCell   *lc;

#ifdef DEBUG
	elog(NOTICE, "valkeyGetOptions");
#endif

	memset(table_options, 0, sizeof(*table_options));
	table_options->address = "127.0.0.1";
	table_options->port = 6379;

	/*
	 * Extract options from FDW objects. We only need to worry about server
	 * options for Valkey
	 *
	 */
	table = GetForeignTable(foreigntableid);
	server = GetForeignServer(table->serverid);
	mapping = GetUserMapping(GetUserId(), table->serverid);

	options = NIL;
	options = list_concat(options, table->options);
	options = list_concat(options, server->options);
	options = list_concat(options, mapping->options);

	/* Loop through the options, and get the server/port */
	foreach(lc, options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "address") == 0)
			table_options->address = defGetString(def);

		if (strcmp(def->defname, "port") == 0)
			table_options->port = valkeyGetIntOption(def, 1, 65535);

		if (strcmp(def->defname, "cluster") == 0)
			table_options->cluster = defGetBoolean(def);

		if (strcmp(def->defname, "tls") == 0)
			table_options->tls = defGetBoolean(def);

		if (strcmp(def->defname, "tls_verify") == 0)
			table_options->tls_verify = valkeyGetTLSVerify(def);

		if (strcmp(def->defname, "tls_server_name") == 0)
			table_options->tls_server_name = defGetString(def);

		if (strcmp(def->defname, "tls_ca_file") == 0)
			table_options->tls_ca_file = defGetString(def);

		if (strcmp(def->defname, "tls_ca_dir") == 0)
			table_options->tls_ca_dir = defGetString(def);

		if (strcmp(def->defname, "tls_cert_file") == 0)
			table_options->tls_cert_file = defGetString(def);

		if (strcmp(def->defname, "tls_key_file") == 0)
			table_options->tls_key_file = defGetString(def);

		if (strcmp(def->defname, "username") == 0)
			table_options->username = defGetString(def);

		if (strcmp(def->defname, "password") == 0)
			table_options->password = defGetString(def);

		if (strcmp(def->defname, "database") == 0)
			table_options->database = valkeyGetIntOption(def, 0, PG_INT32_MAX);

		if (strcmp(def->defname, "tablekeyprefix") == 0)
			table_options->keyprefix = defGetString(def);

		if (strcmp(def->defname, "tablekeyset") == 0)
			table_options->keyset = defGetString(def);

		if (strcmp(def->defname, "singleton_key") == 0)
			table_options->singleton_key = defGetString(def);

		if (strcmp(def->defname, "tabletype") == 0)
		{
			char	   *typeval = defGetString(def);

			if (strcmp(typeval, "hash") == 0)
				table_options->table_type = PG_VALKEY_HASH_TABLE;
			else if (strcmp(typeval, "list") == 0)
				table_options->table_type = PG_VALKEY_LIST_TABLE;
			else if (strcmp(typeval, "set") == 0)
				table_options->table_type = PG_VALKEY_SET_TABLE;
			else if (strcmp(typeval, "zset") == 0)
				table_options->table_type = PG_VALKEY_ZSET_TABLE;
			/* XXX detect error here */
		}
	}
}

/*
 * Release everything a connection owns.  Safe to call more than once; it also
 * runs as a memory context callback, so it must not throw.
 */
static void
valkeyDisconnect(void *arg)
{
	ValkeyConn *conn = (ValkeyConn *) arg;

	if (conn->scan_reply)
		freeReplyObject(conn->scan_reply);
	conn->scan_reply = NULL;

	if (conn->cc)
		valkeyClusterFree(conn->cc);
	conn->cc = NULL;

	if (conn->context)
		valkeyFree(conn->context);
	conn->context = NULL;

	/* must outlive the contexts above, whose sessions refer to it */
	if (conn->ssl_ctx)
		SSL_CTX_free(conn->ssl_ctx);
	conn->ssl_ctx = NULL;
}

static const char *
valkeyTLSError(void)
{
	unsigned long err = ERR_get_error();
	const char *reason = err ? ERR_reason_error_string(err) : NULL;

	return reason ? reason : "unknown TLS error";
}

/* Never prompt on the server's terminal for a private key passphrase. */
static int
valkeyNoPassphrase(char *buf, int size, int rwflag, void *userdata)
{
	return 0;
}

static void
valkeySetupTLS(ValkeyConn *conn, valkeyTableOptions *options)
{
	ERR_clear_error();

	conn->ssl_ctx = SSL_CTX_new(TLS_client_method());
	if (!conn->ssl_ctx)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
				 errmsg("could not create TLS context: %s", valkeyTLSError())));

	SSL_CTX_set_min_proto_version(conn->ssl_ctx, TLS1_2_VERSION);
	SSL_CTX_set_default_passwd_cb(conn->ssl_ctx, valkeyNoPassphrase);
	SSL_CTX_set_verify(conn->ssl_ctx,
					   options->tls_verify == VALKEY_VERIFY_NONE ?
					   SSL_VERIFY_NONE : SSL_VERIFY_PEER, NULL);

	if (options->tls_ca_file || options->tls_ca_dir)
	{
		if (SSL_CTX_load_verify_locations(conn->ssl_ctx, options->tls_ca_file,
										  options->tls_ca_dir) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
					 errmsg("could not load TLS CA certificates: %s",
							valkeyTLSError())));
	}
	else if (SSL_CTX_set_default_verify_paths(conn->ssl_ctx) != 1)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
				 errmsg("could not load system CA certificates: %s",
						valkeyTLSError())));

	if (options->tls_cert_file)
	{
		if (SSL_CTX_use_certificate_chain_file(conn->ssl_ctx,
											   options->tls_cert_file) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
					 errmsg("could not load TLS client certificate \"%s\": %s",
							options->tls_cert_file, valkeyTLSError())));
		if (SSL_CTX_use_PrivateKey_file(conn->ssl_ctx, options->tls_key_file,
										SSL_FILETYPE_PEM) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
					 errmsg("could not load TLS private key \"%s\": %s",
							options->tls_key_file, valkeyTLSError())));
	}

	conn->tls_verify = options->tls_verify;
	conn->tls_server_name = options->tls_server_name;
}

/*
 * Perform the TLS handshake on a freshly connected socket.
 *
 * libvalkey's own valkeyInitiateTLSWithContext() validates the certificate
 * chain but never checks that the certificate belongs to the host we meant to
 * reach, so we set up the SSL object ourselves.  In cluster mode libvalkey
 * calls this for every node it connects or reconnects to, which is why it has
 * the signature of tls_init_fn; "arg" is really our ValkeyConn.
 *
 * This is called from inside libvalkey, so it must report failure through the
 * context and never ereport().
 */
static int
valkeyStartTLS(valkeyContext *context, valkeyTLSContext *arg)
{
	ValkeyConn *conn = (ValkeyConn *) arg;
	struct timeval handshake_timeout = {5, 0};
	struct timeval no_timeout = {0, 0};
	const char *name;
	unsigned char addrbuf[sizeof(struct in6_addr)];
	bool		is_ip;
	bool		ok = true;
	SSL		   *ssl;

	if (context->err)
		return VALKEY_ERR;

	ERR_clear_error();

	name = conn->tls_server_name ? conn->tls_server_name : context->tcp.host;
	is_ip = inet_pton(AF_INET, name, addrbuf) == 1 ||
		inet_pton(AF_INET6, name, addrbuf) == 1;

	ssl = SSL_new(conn->ssl_ctx);
	if (ssl && conn->tls_verify == VALKEY_VERIFY_FULL)
		ok = is_ip ?
			X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name) == 1 :
			SSL_set1_host(ssl, name) == 1;
	/* SNI must not carry an IP address */
	if (ssl && ok && !is_ip)
		ok = SSL_set_tlsext_host_name(ssl, name) == 1;

	if (!ssl || !ok)
	{
		context->err = VALKEY_ERR_OTHER;
		snprintf(context->errstr, sizeof(context->errstr),
				 "could not set up TLS session: %s", valkeyTLSError());
		if (ssl)
			SSL_free(ssl);
		return VALKEY_ERR;
	}

	/*
	 * A server that does not speak TLS may simply never answer, so bound the
	 * handshake.  Ordinary commands are not subject to a timeout.
	 */
	valkeySetTimeout(context, handshake_timeout);

	if (valkeyInitiateTLS(context, ssl) != VALKEY_OK)
	{
		long		verify = SSL_get_verify_result(ssl);

		if (conn->tls_verify != VALKEY_VERIFY_NONE && verify != X509_V_OK)
			snprintf(context->errstr, sizeof(context->errstr),
					 "TLS certificate verification failed: %s",
					 X509_verify_cert_error_string(verify));
		SSL_free(ssl);
		return VALKEY_ERR;
	}

	valkeySetTimeout(context, no_timeout);

	return VALKEY_OK;
}

/*
 * Turn the address option into the "host:port,host:port" list libvalkey
 * wants, adding the default port to entries that lack one.  IPv6 addresses
 * need brackets if they carry their own port.
 */
static char *
valkeySeedNodes(const char *address, int port)
{
	StringInfoData buf;
	char	   *copy = pstrdup(address);
	char	   *save = NULL;
	char	   *tok;

	initStringInfo(&buf);
	for (tok = strtok_r(copy, ", ", &save); tok; tok = strtok_r(NULL, ", ", &save))
	{
		char	   *colon = strchr(tok, ':');
		char	   *close = tok[0] == '[' ? strchr(tok, ']') : NULL;

		if (buf.len > 0)
			appendStringInfoChar(&buf, ',');

		if (close)
		{
			*close = '\0';
			if (close[1] == ':')
				appendStringInfo(&buf, "%s:%s", tok + 1, close + 2);
			else
				appendStringInfo(&buf, "%s:%d", tok + 1, port);
		}
		else if (colon && strchr(colon + 1, ':') == NULL)
			appendStringInfoString(&buf, tok);
		else
			appendStringInfo(&buf, "%s:%d", tok, port);
	}

	return buf.data;
}

/*
 * Connect, authenticate and select the database.
 *
 * The connection lives no longer than the current memory context, so callers
 * need not clean up before throwing an error.
 */
static ValkeyConn *
valkeyOpen(valkeyTableOptions *options)
{
	ValkeyConn *conn = (ValkeyConn *) palloc0(sizeof(ValkeyConn));
	struct timeval timeout = {1, 500000};

	conn->callback.func = valkeyDisconnect;
	conn->callback.arg = conn;
	MemoryContextRegisterResetCallback(CurrentMemoryContext, &conn->callback);

	if (options->tls)
		valkeySetupTLS(conn, options);

	if (options->cluster)
	{
		valkeyClusterOptions copts = {0};

		/* libvalkey applies these to every node it connects to */
		copts.initial_nodes = valkeySeedNodes(options->address, options->port);
		copts.connect_timeout = &timeout;
		copts.username = options->username;
		copts.password = options->password;
		copts.select_db = options->database;
		if (options->tls)
		{
			copts.tls = conn;
			copts.tls_init_fn = valkeyStartTLS;
		}

		conn->cc = valkeyClusterConnectWithOptions(&copts);
		if (!conn->cc || conn->cc->err)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
					 errmsg("failed to connect to Valkey cluster: %s",
							valkeyConnError(conn))));
	}
	else
	{
		valkeyOptions opts = {0};

		VALKEY_OPTIONS_SET_TCP(&opts, options->address, options->port);
		opts.connect_timeout = &timeout;

		conn->context = valkeyConnectWithOptions(&opts);
		if (!conn->context || conn->context->err ||
			(options->tls &&
			 valkeyStartTLS(conn->context, (valkeyTLSContext *) conn) != VALKEY_OK))
			ereport(ERROR,
					(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
					 errmsg("failed to connect to Valkey: %s",
							valkeyConnError(conn))));

		if (options->password)
		{
			valkeyReply *reply;

			if (options->username)
				reply = valkeyExec(conn, "AUTH %s %s",
								   options->username, options->password);
			else
				reply = valkeyExec(conn, "AUTH %s", options->password);
			check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION,
						"failed to authenticate to Valkey", NULL);
			freeReplyObject(reply);
		}

		if (options->database != 0)
		{
			valkeyReply *reply = valkeyExec(conn, "SELECT %d", options->database);

			check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION,
						"failed to select database", NULL);
			freeReplyObject(reply);
		}
	}

	return conn;
}

static const char *
valkeyConnError(ValkeyConn *conn)
{
	const char *err = NULL;

	if (conn->cc)
		err = conn->cc->errstr;
	else if (conn->context)
		err = conn->context->errstr;

	return err && *err ? err : "unknown error";
}

static valkeyReply *
valkeyvExec(ValkeyConn *conn, const char *format, va_list ap)
{
	if (conn->cc)
		return valkeyClustervCommand(conn->cc, format, ap);
	return valkeyvCommand(conn->context, format, ap);
}

/*
 * Run a command, returning the raw reply, or NULL if the connection failed.
 * In cluster mode the command is routed by its first key, so it must have one.
 */
static valkeyReply *
valkeyExec(ValkeyConn *conn, const char *format,...)
{
	valkeyReply *reply;
	va_list		ap;

	va_start(ap, format);
	reply = valkeyvExec(conn, format, ap);
	va_end(ap);

	return reply;
}

/*
 * As valkeyExec, but raise an error unless the command succeeded.  "message"
 * describes the failure, and may contain one %s to be replaced by "arg".
 */
static valkeyReply *
valkeyExecChecked(ValkeyConn *conn, const char *message, const char *arg,
				  const char *format,...)
{
	valkeyReply *reply;
	va_list		ap;

	va_start(ap, format);
	reply = valkeyvExec(conn, format, ap);
	va_end(ap);

	check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION,
				message, arg);
	return reply;
}

static void
check_reply(valkeyReply *reply, ValkeyConn *conn, int error_code,
			const char *message, const char *arg)
{
	char	   *err;

	if (!reply)
		err = pstrdup(valkeyConnError(conn));
	else if (reply->type == VALKEY_REPLY_ERROR)
	{
		err = pstrdup(reply->str);
		freeReplyObject(reply);
	}
	else
		return;

	ereport(ERROR,
			(errcode(error_code),
			 errmsg("%s: %s", arg ? psprintf(message, arg) : message, err)));
}

/*
 * Number of keys in the keyset, or in the whole database.  A cluster has to be
 * asked node by node, as each one only knows about its own keys.
 */
static long long
valkeyCountKeys(ValkeyConn *conn, const char *keyset)
{
	valkeyReply *reply;
	long long	count = 0;

	if (keyset || !conn->cc)
	{
		if (keyset)
			reply = valkeyExecChecked(conn, "failed to get the table size", NULL,
									  "SCARD %s", keyset);
		else
			reply = valkeyExecChecked(conn, "failed to get the table size", NULL,
									  "DBSIZE");
		count = reply->integer;
		freeReplyObject(reply);
	}
	else
	{
		valkeyClusterNodeIterator iter;
		valkeyClusterNode *node;

		valkeyClusterInitNodeIterator(&iter, conn->cc);
		while ((node = valkeyClusterNodeNext(&iter)) != NULL)
		{
			reply = valkeyClusterCommandToNode(conn->cc, node, "DBSIZE");
			check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION,
						"failed to get the table size", NULL);
			count += reply->integer;
			freeReplyObject(reply);
		}
	}

	return count;
}

/*
 * Rename a key.  RENAME only works within one hash slot, so when the new name
 * hashes elsewhere in a cluster we have to copy the value, keeping its expiry,
 * and then delete the original.  That is not atomic: a failure between the two
 * steps leaves both keys behind, which is preferable to leaving neither.
 */
static void
valkeyRenameKey(ValkeyConn *conn, char *oldkey, char *newkey)
{
	const char *message = "failure renaming key %s";
	valkeyReply *reply;
	valkeyReply *dump;
	long long	ttl;

	if (!conn->cc ||
		valkeyClusterGetSlotByKey(oldkey) == valkeyClusterGetSlotByKey(newkey))
	{
		freeReplyObject(valkeyExecChecked(conn, message, oldkey,
										  "RENAME %s %s", oldkey, newkey));
		return;
	}

	reply = valkeyExecChecked(conn, message, oldkey, "PTTL %s", oldkey);
	ttl = reply->integer;
	freeReplyObject(reply);

	dump = valkeyExecChecked(conn, message, oldkey, "DUMP %s", oldkey);
	if (dump->type != VALKEY_REPLY_STRING)
	{
		freeReplyObject(dump);
		ereport(ERROR,
				(errcode(ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION),
				 errmsg("failure renaming key %s: no such key", oldkey)));
	}

	/* no REPLACE, so this fails if someone else just created the new key */
	reply = valkeyExec(conn, "RESTORE %s %lld %b", newkey,
					   ttl > 0 ? ttl : 0LL, dump->str, dump->len);
	freeReplyObject(dump);
	check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION,
				message, oldkey);
	freeReplyObject(reply);

	freeReplyObject(valkeyExecChecked(conn, message, oldkey,
									  "DEL %s", oldkey));
}

static void
valkeyGetForeignRelSize(PlannerInfo *root,
					   RelOptInfo *baserel,
					   Oid foreigntableid)
{
	ValkeyFdwPlanState *fdw_private;
	valkeyTableOptions table_options;
	ValkeyConn *conn;

#ifdef DEBUG
	elog(NOTICE, "valkeyGetForeignRelSize");
#endif

	fdw_private = (ValkeyFdwPlanState *) palloc(sizeof(ValkeyFdwPlanState));
	baserel->fdw_private = (void *) fdw_private;

	valkeyGetOptions(foreigntableid, &table_options);
	fdw_private->svr_address = table_options.address;

	if (table_options.singleton_key &&
		table_options.table_type == PG_VALKEY_SCALAR_TABLE)
	{
		baserel->rows = 1;
		return;
	}

	conn = valkeyOpen(&table_options);

	if (table_options.singleton_key)
	{
		const char *command = NULL;
		valkeyReply *reply;

		switch (table_options.table_type)
		{
			case PG_VALKEY_HASH_TABLE:
				command = "HLEN %s";
				break;
			case PG_VALKEY_LIST_TABLE:
				command = "LLEN %s";
				break;
			case PG_VALKEY_SET_TABLE:
				command = "SCARD %s";
				break;
			case PG_VALKEY_ZSET_TABLE:
				command = "ZCARD %s";
				break;
			case PG_VALKEY_SCALAR_TABLE:
				Assert(false);	/* handled above */
				break;
		}

		reply = valkeyExecChecked(conn, "failed to get the table size", NULL,
								  command, table_options.singleton_key);
		baserel->rows = reply->integer;
		freeReplyObject(reply);
	}
	else
	{
		baserel->rows = valkeyCountKeys(conn, table_options.keyset);

		/*
		 * Counting the keys that match a prefix means visiting all of them,
		 * so use a fairly dubious heuristic instead.
		 */
		if (table_options.keyprefix)
			baserel->rows = (double) ((long long) baserel->rows / 20);
	}

	valkeyDisconnect(conn);
}

/*
 * valkeyGetForeignPaths
 *		Create possible access paths for a scan on the foreign table
 *
 *		Currently we don't support any push-down feature, so there is only one
 *		possible access path, which simply returns all records in valkey.
 */
static void
valkeyGetForeignPaths(PlannerInfo *root,
					 RelOptInfo *baserel,
					 Oid foreigntableid)
{
	ValkeyFdwPlanState *fdw_private = baserel->fdw_private;

	Cost		startup_cost,
				total_cost;

#ifdef DEBUG
	elog(NOTICE, "valkeyGetForeignPaths");
#endif

	if (strcmp(fdw_private->svr_address, "127.0.0.1") == 0 ||
		strcmp(fdw_private->svr_address, "localhost") == 0)
		startup_cost = 10;
	else
		startup_cost = 25;

	total_cost = startup_cost + baserel->rows;


	/* Create a ForeignPath node and add it as only possible path */
	add_path(baserel, (Path *)
			 create_foreignscan_path(root, baserel,
									 NULL,      /* default pathtarget */
									 baserel->rows,
#if PG_VERSION_NUM >= 180000
									 0,			/* no disabled nodes */
#endif
									 startup_cost,
									 total_cost,
									 NIL,		/* no pathkeys */
									 NULL,		/* no outer rel either */
									 NULL,      /* no extra plan */
									 NIL,       /* no fdw_restrictinfo list */
									 NIL));		/* no fdw_private data */

}

static ForeignScan *
valkeyGetForeignPlan(PlannerInfo *root,
					RelOptInfo *baserel,
					Oid foreigntableid,
					ForeignPath *best_path,
					List *tlist,
					List *scan_clauses,
					Plan *outer_plan)
{
	Index		scan_relid = baserel->relid;

#ifdef DEBUG
	elog(NOTICE, "valkeyGetForeignPlan");
#endif

	/*
	 * We have no native ability to evaluate restriction clauses, so we just
	 * put all the scan_clauses into the plan node's qual list for the
	 * executor to check.  So all we have to do here is strip RestrictInfo
	 * nodes from the clauses and ignore pseudoconstants (which will be
	 * handled elsewhere).
	 */
	scan_clauses = extract_actual_clauses(scan_clauses, false);

	/* Create the ForeignScan node */
	return make_foreignscan(tlist,
							scan_clauses,
							scan_relid,
							NIL,	/* no expressions to evaluate */
							NIL,	/* no private state either */
							NIL,    /* no custom tlist */
							NIL,    /* no remote quals */
							outer_plan);
}

/*
 * fileExplainForeignScan
 *		Produce extra output for EXPLAIN
 */
static void
valkeyExplainForeignScan(ForeignScanState *node, ExplainState *es)
{
	ValkeyFdwExecutionState *festate = (ValkeyFdwExecutionState *) node->fdw_state;
	long long	size;

#ifdef DEBUG
	elog(NOTICE, "valkeyExplainForeignScan");
#endif

	if (!es->costs)
		return;

	/* see valkeyGetForeignRelSize for the prefix heuristic */
	size = valkeyCountKeys(festate->conn, festate->keyset);

	ExplainPropertyInteger("Foreign Valkey Table Size", "b",
						   festate->keyprefix ? size / 20 : size,
						   es);
}

/*
 * valkeyBeginForeignScan
 *		Initiate access to the database
 */
static void
valkeyBeginForeignScan(ForeignScanState *node, int eflags)
{
	valkeyTableOptions table_options;
	char	   *qual_key = NULL;
	char	   *qual_value = NULL;
	bool		pushdown = false;
	ValkeyFdwExecutionState *festate;
	ListCell   *lc;

#ifdef DEBUG
	elog(NOTICE, "BeginForeignScan");
#endif

	/* Fetch options  */
	valkeyGetOptions(RelationGetRelid(node->ss.ss_currentRelation),
					&table_options);

	/* See if we've got a qual we can push down */
	foreach(lc, node->ss.ps.plan->qual)
	{
		/* Only the first qual can be pushed down to Valkey */
		valkeyGetQual((Node *) lfirst(lc),
					  node->ss.ss_currentRelation->rd_att,
					  &qual_key, &qual_value, &pushdown);
		if (pushdown)
			break;
	}

	/* Stash away the state info we have already */
	festate = (ValkeyFdwExecutionState *) palloc0(sizeof(ValkeyFdwExecutionState));
	node->fdw_state = (void *) festate;
	festate->keyprefix = table_options.keyprefix;
	festate->keyset = table_options.keyset;
	festate->singleton_key = table_options.singleton_key;
	festate->table_type = table_options.table_type;
	festate->qual_value = pushdown ? qual_value : NULL;
	festate->mctxt = CurrentMemoryContext;
	festate->conn = valkeyOpen(&table_options);

	/*
	 * If the statement can add keys, or rename them, then a scan that fetches
	 * keys as it goes could come across its own results and process them
	 * again.  That is all but certain in a cluster, where a renamed key often
	 * moves to a node we have yet to scan.  So list all the keys up front,
	 * which has to happen here as every scan in the statement is started
	 * before any of it is executed.
	 */
	festate->list_first =
		node->ss.ps.state->es_plannedstmt->hasModifyingCTE ||
		(node->ss.ps.state->es_plannedstmt->commandType != CMD_SELECT &&
		 node->ss.ps.state->es_plannedstmt->commandType != CMD_DELETE);

	/* OK, we connected. If this is an EXPLAIN, bail out now */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;

	festate->attinmeta =
		TupleDescGetAttInMetadata(node->ss.ss_currentRelation->rd_att);

	valkeyStartScan(festate);
}

/* Keep a reply for as long as the scan needs it, releasing the previous one */
static void
valkeyHoldReply(ValkeyFdwExecutionState *festate, valkeyReply *reply)
{
	if (festate->conn->scan_reply)
		freeReplyObject(festate->conn->scan_reply);
	festate->conn->scan_reply = reply;
}

/*
 * Position the scan before its first row.  Used both to begin and to restart a
 * scan.
 */
static void
valkeyStartScan(ValkeyFdwExecutionState *festate)
{
	ValkeyConn *conn = festate->conn;
	const char *message = "failed to list keys";
	valkeyReply *reply = NULL;

	festate->row = 0;

	/* When restarting, don't look again at what we may have modified */
	if (festate->list_first && (festate->keys || festate->rows))
		return;

	festate->rows = NULL;
	valkeyHoldReply(festate, NULL);

	if (festate->singleton_key)
	{
		char	   *key = festate->singleton_key;

		/*
		 * We're not using cursors for now for singleton key tables. The
		 * theory is that we don't expect them to be so large in normal use
		 * that we would get any significant benefit from doing so, and in any
		 * case scanning them in a single step is not going to tie things up
		 * like scannoing the whole Valkey database could.
		 */

		switch (festate->table_type)
		{
			case PG_VALKEY_SCALAR_TABLE:
				reply = valkeyExecChecked(conn, message, NULL, "GET %s", key);
				break;
			case PG_VALKEY_HASH_TABLE:
				/* the singleton case where a qual pushdown makes most sense */
				if (festate->qual_value)
					reply = valkeyExecChecked(conn, message, NULL, "HGET %s %s",
											  key, festate->qual_value);
				else
					reply = valkeyExecChecked(conn, message, NULL, "HGETALL %s", key);
				break;
			case PG_VALKEY_LIST_TABLE:
				reply = valkeyExecChecked(conn, message, NULL, "LRANGE %s 0 -1", key);
				break;
			case PG_VALKEY_SET_TABLE:
				reply = valkeyExecChecked(conn, message, NULL, "SMEMBERS %s", key);
				break;
			case PG_VALKEY_ZSET_TABLE:
				reply = valkeyExecChecked(conn, message, NULL,
										  "ZRANGEBYSCORE %s -inf inf WITHSCORES", key);
				break;
		}

		valkeyHoldReply(festate, reply);
		festate->rows = reply;
	}
	else if (festate->qual_value)
	{
		/*
		 * if we have a qual, make sure it's a member of the keyset or has the
		 * right prefix if either of these options is specified.
		 *
		 * If not set row to -1 to indicate failure
		 */
		if (festate->keyset)
		{
			reply = valkeyExecChecked(conn, message, NULL, "SISMEMBER %s %s",
									  festate->keyset, festate->qual_value);
			if (reply->integer != 1)
				festate->row = -1;
			freeReplyObject(reply);
		}
		else if (festate->keyprefix)
		{
			if (strncmp(festate->qual_value, festate->keyprefix,
						strlen(festate->keyprefix)) != 0)
				festate->row = -1;
		}

		/*
		 * For a qual we don't want to scan at all, just check that the key
		 * exists. We do this check in adddition to the keyset/keyprefix
		 * checks, is any, so we know the item is really there.
		 */
		reply = valkeyExecChecked(conn, message, NULL, "EXISTS %s",
								  festate->qual_value);
		if (reply->integer == 0)
			festate->row = -1;
		freeReplyObject(reply);
	}
	else
	{
		/* no qual - do a cursor scan, which valkeyFetchKeys will start */
		strlcpy(festate->cursor, "0", sizeof(festate->cursor));
		festate->scan_done = false;
		festate->nodes = NIL;

		/*
		 * SCAN only covers the node it is sent to, so we have to visit each
		 * primary in turn.  Remember them by address, because libvalkey frees
		 * its node structures whenever it refreshes the slot map.  (A keyset
		 * is a single key, so SSCAN is routed like any other command.)
		 */
		if (conn->cc && !festate->keyset)
		{
			MemoryContext oldcontext = MemoryContextSwitchTo(festate->mctxt);
			valkeyClusterNodeIterator iter;
			valkeyClusterNode *node;

			valkeyClusterInitNodeIterator(&iter, conn->cc);
			while ((node = valkeyClusterNodeNext(&iter)) != NULL)
				festate->nodes = lappend(festate->nodes, pstrdup(node->addr));
			MemoryContextSwitchTo(oldcontext);
		}

		if (festate->list_first)
			valkeyListKeys(festate);
	}
}

static int
valkeyCompareKeys(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

/*
 * Run the whole key scan, leaving the keys in festate->keys.  As SCAN may
 * return a key more than once, also make sure that we only process it once.
 */
static void
valkeyListKeys(ValkeyFdwExecutionState *festate)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(festate->mctxt);
	size_t		size = 1024;

	festate->keys = (char **) palloc(size * sizeof(char *));
	festate->nkeys = 0;

	while (!festate->scan_done)
	{
		CHECK_FOR_INTERRUPTS();
		valkeyFetchKeys(festate);

		while (festate->nkeys + festate->rows->elements > size)
		{
			size *= 2;
			festate->keys = (char **) repalloc_huge(festate->keys,
													size * sizeof(char *));
		}
		for (size_t i = 0; i < festate->rows->elements; i++)
			festate->keys[festate->nkeys++] =
				pstrdup(festate->rows->element[i]->str);
	}

	festate->rows = NULL;
	valkeyHoldReply(festate, NULL);

	qsort(festate->keys, festate->nkeys, sizeof(char *), valkeyCompareKeys);
	festate->nkeys = qunique(festate->keys, festate->nkeys, sizeof(char *),
							 valkeyCompareKeys);

	MemoryContextSwitchTo(oldcontext);
}

/*
 * Run SCAN on the cluster node we are currently working through.
 */
static valkeyReply *
valkeyScanNode(ValkeyFdwExecutionState *festate)
{
	valkeyClusterContext *cc = festate->conn->cc;
	const char *addr = (const char *) linitial(festate->nodes);
	valkeyClusterNodeIterator iter;
	valkeyClusterNode *node;

	valkeyClusterInitNodeIterator(&iter, cc);
	while ((node = valkeyClusterNodeNext(&iter)) != NULL)
	{
		if (strcmp(node->addr, addr) != 0)
			continue;

		if (festate->keyprefix)
			return valkeyClusterCommandToNode(cc, node, "SCAN %s MATCH %s*" COUNT,
											  festate->cursor, festate->keyprefix);
		return valkeyClusterCommandToNode(cc, node, "SCAN %s" COUNT,
										  festate->cursor);
	}

	/* Carrying on would silently leave out that node's keys */
	ereport(ERROR,
			(errcode(ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION),
			 errmsg("Valkey cluster topology changed during scan"),
			 errdetail("Node %s is no longer a primary.", addr),
			 errhint("Retry the query.")));
	return NULL;				/* keep compiler quiet */
}

/*
 * Fetch the next batch of keys into festate->rows.  The batch may well be
 * empty even though there are more to come.
 */
static void
valkeyFetchKeys(ValkeyFdwExecutionState *festate)
{
	ValkeyConn *conn = festate->conn;
	valkeyReply *reply;

	if (festate->keyset)
		reply = valkeyExec(conn, "SSCAN %s %s" COUNT,
						   festate->keyset, festate->cursor);
	else if (festate->nodes != NIL)
		reply = valkeyScanNode(festate);
	else if (festate->keyprefix)
		reply = valkeyExec(conn, "SCAN %s MATCH %s*" COUNT,
						   festate->cursor, festate->keyprefix);
	else
		reply = valkeyExec(conn, "SCAN %s" COUNT, festate->cursor);

	check_reply(reply, conn, ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION,
				"failed to list keys", NULL);
	valkeyHoldReply(festate, reply);

	if (reply->type != VALKEY_REPLY_ARRAY || reply->elements != 2 ||
		reply->element[0]->type != VALKEY_REPLY_STRING ||
		reply->element[1]->type != VALKEY_REPLY_ARRAY)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_UNABLE_TO_CREATE_REPLY),
				 errmsg("unexpected reply to key scan")));

	strlcpy(festate->cursor, reply->element[0]->str, sizeof(festate->cursor));
	festate->rows = reply->element[1];
	festate->row = 0;

	/* a zero cursor means this node, or the only server, is exhausted */
	if (strcmp(festate->cursor, "0") == 0)
	{
		if (festate->nodes != NIL)
			festate->nodes = list_delete_first(festate->nodes);
		festate->scan_done = (festate->nodes == NIL);
	}
}

/*
 * valkeyIterateForeignScan
 *		Read next record from the data file and store it into the
 *		ScanTupleSlot as a virtual tuple
 *
 * We have now spearated this into two streams of logic - one
 * for singleton key tables and one for multi-key tables.
 */

static TupleTableSlot *
valkeyIterateForeignScan(ForeignScanState *node)
{
	ValkeyFdwExecutionState *festate = (ValkeyFdwExecutionState *) node->fdw_state;

	if (festate->singleton_key)
		return valkeyIterateForeignScanSingleton(node);
	else
		return valkeyIterateForeignScanMulti(node);
}

static inline TupleTableSlot *
valkeyIterateForeignScanMulti(ForeignScanState *node)
{
	ValkeyFdwExecutionState *festate = (ValkeyFdwExecutionState *) node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;

#ifdef DEBUG
	elog(NOTICE, "valkeyIterateForeignScanMulti");
#endif

	/* Cleanup */
	ExecClearTuple(slot);

	/*
	 * -1 means we failed the qual test, so there are no rows or we've already
	 * processed the qual
	 */
	while (festate->row > -1)
	{
		valkeyReply *reply;
		const char *command = NULL;
		char	   *values[2];

		CHECK_FOR_INTERRUPTS();

		if (festate->qual_value != NULL)
		{
			values[0] = festate->qual_value;
			/* make sure we don't try to process the qual row twice */
			festate->row = -1;
		}
		else if (festate->keys)
		{
			if (festate->row >= (long long) festate->nkeys)
				return slot;
			values[0] = festate->keys[festate->row++];
		}
		else
		{
			/*
			 * If we're out of rows on the cursor, fetch the next set. Keep
			 * going until we get a result back that actually has some rows.
			 */
			while (festate->rows == NULL ||
				   festate->row >= (long long) festate->rows->elements)
			{
				if (festate->scan_done)
					return slot;
				CHECK_FOR_INTERRUPTS();
				valkeyFetchKeys(festate);
			}
			values[0] = festate->rows->element[festate->row++]->str;
		}

		switch (festate->table_type)
		{
			case PG_VALKEY_HASH_TABLE:
				command = "HGETALL %s";
				break;
			case PG_VALKEY_LIST_TABLE:
				command = "LRANGE %s 0 -1";
				break;
			case PG_VALKEY_SET_TABLE:
				command = "SMEMBERS %s";
				break;
			case PG_VALKEY_ZSET_TABLE:
				command = "ZRANGE %s 0 -1";
				break;
			case PG_VALKEY_SCALAR_TABLE:
				command = "GET %s";
				break;
		}

		reply = valkeyExec(festate->conn, command, values[0]);

		/*
		 * A key of some other type just isn't part of this table, and nor is
		 * one that has disappeared since we listed it.  Any other error, such
		 * as part of a cluster being down, must not look like a missing row.
		 */
		if (!reply || (reply->type == VALKEY_REPLY_ERROR &&
					   strncmp(reply->str, "WRONGTYPE", 9) != 0))
			check_reply(reply, festate->conn, ERRCODE_FDW_UNABLE_TO_CREATE_REPLY,
						"failed to get the value for key \"%s\"", values[0]);

		values[1] = NULL;
		if (reply->type == VALKEY_REPLY_INTEGER)
			values[1] = psprintf("%lld", reply->integer);
		else if (reply->type == VALKEY_REPLY_STRING)
			values[1] = reply->str;
		else if (reply->type == VALKEY_REPLY_ARRAY)
			values[1] = process_valkey_array(reply, festate->table_type);

		if (values[1])
			ExecStoreHeapTuple(BuildTupleFromCStrings(festate->attinmeta, values),
							   slot, false);

		freeReplyObject(reply);

		if (!TupIsNull(slot))
			break;
	}

	return slot;
}

static inline TupleTableSlot *
valkeyIterateForeignScanSingleton(ForeignScanState *node)
{
	bool		found;
	char	   *key = NULL;
	char	   *data = NULL;
	char	  **values;
	HeapTuple	tuple;

	ValkeyFdwExecutionState *festate = (ValkeyFdwExecutionState *) node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;

#ifdef DEBUG
	elog(NOTICE, "valkeyIterateForeignScanSingleton");
#endif

	/* Cleanup */
	ExecClearTuple(slot);

	if (festate->row < 0)
		return slot;

	/* Get the next record, and set found */
	found = false;

	if (festate->table_type == PG_VALKEY_SCALAR_TABLE)
	{
		festate->row = -1;		/* just one row for a scalar */
		switch (festate->rows->type)
		{
			case VALKEY_REPLY_INTEGER:
				key = (char *) palloc(sizeof(char) * 64);
				snprintf(key, 64, "%lld", festate->rows->integer);
				found = true;
				break;

			case VALKEY_REPLY_STRING:
				key = festate->rows->str;
				found = true;
				break;

			case VALKEY_REPLY_ARRAY:
				ereport(ERROR, (errcode(ERRCODE_FDW_UNABLE_TO_CREATE_REPLY),
				errmsg("not expecting an array for a singleton scalar table")
								));
				break;
		}
	}
	else if (festate->table_type == PG_VALKEY_HASH_TABLE && festate->qual_value)
	{
		festate->row = -1;		/* just one row for qual'd search in a hash */
		key = festate->qual_value;
		switch (festate->rows->type)
		{
			case VALKEY_REPLY_INTEGER:
				data = (char *) palloc(sizeof(char) * 64);
				snprintf(data, 64, "%lld", festate->rows->integer);
				found = true;
				break;

			case VALKEY_REPLY_STRING:
				data = festate->rows->str;
				found = true;
				break;

			case VALKEY_REPLY_ARRAY:
				ereport(ERROR, (errcode(ERRCODE_FDW_UNABLE_TO_CREATE_REPLY),
								errmsg("not expecting an array for a single hash property: %s", festate->qual_value)
								));
				break;
		}
	}
	else if (festate->row < (long long) festate->rows->elements)
	{
		/* everything else comes in as an array reply type */
		found = true;
		key = festate->rows->element[festate->row]->str;
		festate->row++;
		if (festate->table_type == PG_VALKEY_HASH_TABLE ||
			festate->table_type == PG_VALKEY_ZSET_TABLE)
		{
			valkeyReply *dreply = festate->rows->element[festate->row];

			switch (dreply->type)
			{
				case VALKEY_REPLY_INTEGER:
					data = (char *) palloc(sizeof(char) * 64);
					snprintf(data, 64, "%lld", dreply->integer);
					break;

				case VALKEY_REPLY_STRING:
					data = dreply->str;
					break;

				case VALKEY_REPLY_ARRAY:
					ereport(ERROR, (errcode(ERRCODE_FDW_UNABLE_TO_CREATE_REPLY),
									errmsg("not expecting array for a hash value or zset score")
									));
					break;
			}
			festate->row++;
		}
	}

	/* Build the tuple */
	values = (char **) palloc(sizeof(char *) * 2);

	if (found)
	{
		values[0] = key;
		values[1] = data;
		tuple = BuildTupleFromCStrings(festate->attinmeta, values);
		ExecStoreHeapTuple(tuple, slot, false);
	}

	return slot;
}

/*
 * valkeyEndForeignScan
 *		Finish scanning foreign table and dispose objects used for this scan
 */
static void
valkeyEndForeignScan(ForeignScanState *node)
{
	ValkeyFdwExecutionState *festate = (ValkeyFdwExecutionState *) node->fdw_state;

#ifdef DEBUG
	elog(NOTICE, "valkeyEndForeignScan");
#endif

	if (festate)
		valkeyDisconnect(festate->conn);
}

/*
 * valkeyReScanForeignScan
 *		Rescan table, possibly with new parameters
 */
static void
valkeyReScanForeignScan(ForeignScanState *node)
{
#ifdef DEBUG
	elog(NOTICE, "valkeyReScanForeignScan");
#endif

	/*
	 * We only hold the latest batch of keys, so there is nothing to rewind to
	 * and the scan has to start over.
	 */
	valkeyStartScan((ValkeyFdwExecutionState *) node->fdw_state);
}

static void
valkeyGetQual(Node *node, TupleDesc tupdesc, char **key, char **value, bool *pushdown)
{
	*key = NULL;
	*value = NULL;
	*pushdown = false;

	if (!node)
		return;

	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;
		Node	   *left,
				   *right;
		AttrNumber	varattno;

		if (list_length(op->args) != 2)
			return;

		left = list_nth(op->args, 0);

		if (!IsA(left, Var))
			return;

		varattno = ((Var *) left)->varattno;

		right = list_nth(op->args, 1);

		/*
		 * We can push down this qual if: - The operatory is TEXTEQ - The
		 * qual is on the key column
		 *
		 * Check the operator before looking at the constant, which is only
		 * known to be text if it matches.
		 */
		if (IsA(right, Const) && !((Const *) right)->constisnull &&
			op->opfuncid == PROCID_TEXTEQ && varattno > 0)
		{
			*key = NameStr(TupleDescAttr(tupdesc, varattno - 1)->attname);
			*value = TextDatumGetCString(((Const *) right)->constvalue);

			if (strcmp(*key, "key") == 0)
				*pushdown = true;

			return;
		}
	}

	return;
}


static char *
process_valkey_array(valkeyReply *reply, valkey_table_type type)
{
	StringInfo	res = makeStringInfo();
	bool		need_sep = false;

	appendStringInfoChar(res, '{');
	for (int i = 0; i < reply->elements; i++)
	{
		valkeyReply *ir = reply->element[i];

		if (need_sep)
			appendStringInfoChar(res, ',');
		need_sep = true;
		if (ir->type == VALKEY_REPLY_ARRAY)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),	/* ??? */
					 errmsg("nested array returns not yet supported")));
		switch (ir->type)
		{
			case VALKEY_REPLY_STATUS:
			case VALKEY_REPLY_STRING:
				{
					char	   *buff;
					char	   *crs;

					pg_verifymbstr(ir->str, ir->len, false);
					buff = palloc(ir->len * 2 + 3);
					crs = buff;
					*crs++ = '"';
					for (int j = 0; j < ir->len; j++)
					{
						if (ir->str[j] == '"' || ir->str[j] == '\\')
							*crs++ = '\\';
						*crs++ = ir->str[j];
					}
					*crs++ = '"';
					*crs = '\0';
					appendStringInfoString(res, buff);
					pfree(buff);
				}
				break;
			case VALKEY_REPLY_INTEGER:
				appendStringInfo(res, "%lld", ir->integer);
				break;
			case VALKEY_REPLY_NIL:
				appendStringInfoString(res, "NULL");
				break;
			default:
				break;
		}
	}
	appendStringInfoChar(res, '}');

	return res->data;
}



static void
valkeyAddForeignUpdateTargets(PlannerInfo *root,
							 Index rtindex,
							 RangeTblEntry *target_rte,
							 Relation target_relation)
{
	Var		   *var;

	/* assumes that this isn't attisdropped */
	Form_pg_attribute attr =
		TupleDescAttr(RelationGetDescr(target_relation), 0);

#ifdef DEBUG
	elog(NOTICE, "valkeyAddForeignUpdateTargets");
#endif

	/*
	 * Code adapted from  postgres_fdw
	 *
	 * In Valkey, we need the key name. It's the first column in the table
	 * regardless of the table type. Knowing the key, we can update or delete
	 * it.
	 */

	/* Make a Var representing the desired value */
	var = makeVar(rtindex,
				  1,
				  attr->atttypid,
				  attr->atttypmod,
				  InvalidOid,
				  0);

	/* register it as a row-identity column needed by this target rel */
	add_row_identity_var(root, var, rtindex, VALKEYMODKEYNAME);

}

static List *
valkeyPlanForeignModify(PlannerInfo *root,
					   ModifyTable *plan,
					   Index resultRelation,
					   int subplan_index)
{
	CmdType		operation = plan->operation;
	RangeTblEntry *rte = planner_rt_fetch(resultRelation, root);
	Relation	rel;
	List	   *targetAttrs = NIL;
	List	   *array_elem_list = NIL;
	TupleDesc	tupdesc;
	Oid			array_element_type = InvalidOid;

#ifdef DEBUG
	elog(NOTICE, "valkeyPlanForeignModify");
#endif

	/*
	 * RETURNING list not supported
	 */
	if (plan->returningLists)
		elog(ERROR, "RETURNING is not supported by this FDW");

	rel = table_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(rel);

	/* if the second attribute exists and it's an array, get the element type */
	if (tupdesc->natts > 1)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, 1);

		array_element_type = get_element_type(attr->atttypid);
	}

	array_elem_list = lappend_oid(array_elem_list, array_element_type);


	if (operation == CMD_INSERT)
	{
		int			attnum;

		for (attnum = 1; attnum <= tupdesc->natts; attnum++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, attnum - 1);

			if (!attr->attisdropped)
				targetAttrs = lappend_int(targetAttrs, attnum);
		}

	}
	else if (operation == CMD_UPDATE)
	{

		/* code borrowed from mysql fdw */

		RelOptInfo *rrel = find_base_rel(root, resultRelation);
		Bitmapset  *tmpset = get_rel_all_updated_cols(root, rrel);
		int	colidx = -1;

		while ((colidx = bms_next_member(tmpset, colidx)) >= 0)
		{
			AttrNumber col = colidx + FirstLowInvalidHeapAttributeNumber;
			if (col <= InvalidAttrNumber)		/* shouldn't happen */
				elog(ERROR, "system-column update is not supported");

			targetAttrs = lappend_int(targetAttrs, col);
		}

	}

	/* nothing extra needed for DELETE - all it needs is the resjunk column */

	table_close(rel, NoLock);

	return list_make2(targetAttrs, array_elem_list);
}

static void
valkeyBeginForeignModify(ModifyTableState *mtstate,
						ResultRelInfo *rinfo,
						List *fdw_private,
						int subplan_index,
						int eflags)
{
	valkeyTableOptions table_options;
	ValkeyFdwModifyState *fmstate;
	Relation	rel = rinfo->ri_RelationDesc;
	ListCell   *lc;
	Oid			typefnoid;
	bool		isvarlena;
	CmdType		op = mtstate->operation;
	int			n_attrs;
	List	   *array_elem_list;

#ifdef DEBUG
	elog(NOTICE, "valkeyBeginForeignModify");
#endif

	/* Fetch options  */
	valkeyGetOptions(RelationGetRelid(rel),
					&table_options);


	fmstate = (ValkeyFdwModifyState *) palloc0(sizeof(ValkeyFdwModifyState));
	rinfo->ri_FdwState = fmstate;
	fmstate->rel = rel;
	fmstate->keyprefix = table_options.keyprefix;
	fmstate->keyset = table_options.keyset;
	fmstate->singleton_key = table_options.singleton_key;
	fmstate->table_type = table_options.table_type;
	fmstate->target_attrs = (List *) list_nth(fdw_private, 0);

	n_attrs = list_length(fmstate->target_attrs);
	fmstate->p_flinfo = (FmgrInfo *) palloc0(sizeof(FmgrInfo) * (n_attrs + 1));
	fmstate->targetDims = (int *) palloc0(sizeof(int) * (n_attrs + 1));

	array_elem_list = (List *) list_nth(fdw_private, 1);
	fmstate->array_elem_type = list_nth_oid(array_elem_list, 0);

	fmstate->p_nums = 0;

	if (op == CMD_UPDATE || op == CMD_DELETE)
	{
		Plan	   *subplan = outerPlanState(mtstate)->plan;
		Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(rel), 0);		/* key is first */

		fmstate->keyAttno = ExecFindJunkAttributeInTlist(subplan->targetlist,
														 VALKEYMODKEYNAME);

		getTypeOutputInfo(attr->atttypid, &typefnoid, &isvarlena);
		fmgr_info(typefnoid, &fmstate->p_flinfo[fmstate->p_nums]);
		fmstate->p_nums++;

	}

	if (op == CMD_UPDATE || op == CMD_INSERT)
	{

		fmstate->targetDims = (int *) palloc0(sizeof(int) * (n_attrs + 1));

		foreach(lc, fmstate->target_attrs)
		{
			int			attnum = lfirst_int(lc);
			Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
			Oid			elem = attr->attndims ?
			get_element_type(attr->atttypid) :
			attr->atttypid;

			/*
			 * most non-singleton table types require an array, not text as
			 * value
			 */
			if (op == CMD_UPDATE && attnum > 1 &&
				attr->attndims == 0 && !fmstate->singleton_key &&
				fmstate->table_type != PG_VALKEY_SCALAR_TABLE)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				  errmsg("value update not supported for this type of table")
						 ));
			}

			/*
			 * If the item is an array, store the output details for its
			 * element type, otherwise for the actual type. This saves us
			 * doing lookups later on.
			 */
			fmstate->targetDims[fmstate->p_nums] = attr->attndims;
			getTypeOutputInfo(elem, &typefnoid, &isvarlena);
			fmgr_info(typefnoid, &fmstate->p_flinfo[fmstate->p_nums]);
			fmstate->p_nums++;
		}
	}

	/*
	 * Now do some sanity checking on the number of table attributes. Since we
	 * do these here we can assume everthing is OK when we do the per row
	 * functions.
	 */

	if (op == CMD_INSERT)
	{
		if (table_options.singleton_key)
		{
			if (table_options.table_type == PG_VALKEY_ZSET_TABLE && fmstate->p_nums < 2)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("operation not supported for singleton zset "
								"table without priorities column")
						 ));
			else if (fmstate->p_nums != ((table_options.table_type == PG_VALKEY_HASH_TABLE || table_options.table_type == PG_VALKEY_ZSET_TABLE) ? 2 : 1))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("table has incorrect number of columns: %d for type %d", fmstate->p_nums, table_options.table_type)
						 ));
		}
		else if (fmstate->p_nums != 2)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("table has incorrect number of columns")
					 ));
		}
	}
	else if (op == CMD_UPDATE)
	{
		if (table_options.singleton_key && fmstate->table_type == PG_VALKEY_LIST_TABLE)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("update not supported for this type of table")
					 ));
	}
	else	/* DELETE */
	{
		if (table_options.singleton_key && fmstate->table_type == PG_VALKEY_LIST_TABLE)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("delete not supported for this type of table")
					 ));
	}

	/*
	 * all the checks have been done but no actual work done or connections
	 * made. That makes this the right spot to return if we're doing explain
	 * only.
	 */

	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;

	/* Finally, connect to the server */
	fmstate->conn = valkeyOpen(&table_options);
}

/*
 * Store the elements of an array value under a key, which must not exist yet.
 */
static void
valkeyStoreArray(ValkeyFdwModifyState *fmstate, char *key, char **vals, int nitems)
{
	ValkeyConn *conn = fmstate->conn;
	valkeyReply *reply = NULL;

	for (int i = 0; i < nitems; i++)
	{
		switch (fmstate->table_type)
		{
			case PG_VALKEY_SET_TABLE:
				reply = valkeyExecChecked(conn, "could not add set member %s",
										  vals[i], "SADD %s %s", key, vals[i]);
				break;
			case PG_VALKEY_LIST_TABLE:
				reply = valkeyExecChecked(conn, "could not add value %s",
										  vals[i], "RPUSH %s %s", key, vals[i]);
				break;
			case PG_VALKEY_HASH_TABLE:
				/* the caller has checked that there is an even number */
				reply = valkeyExecChecked(conn, "could not add key %s",
										  vals[i], "HSET %s %s %s", key,
										  vals[i], vals[i + 1]);
				i++;
				break;
			case PG_VALKEY_ZSET_TABLE:

				/*
				 * score comes BEFORE value in ZADD, which seems slightly
				 * perverse
				 */
				reply = valkeyExecChecked(conn, "could not add key %s",
										  vals[i], "ZADD %s %d %s", key, i,
										  vals[i]);
				break;
			default:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("array values not supported for this type of table")
						 ));
		}
		freeReplyObject(reply);
	}
}

/*
 * Break up an array value into the strings to store in Valkey.
 */
static char **
valkeyArrayItems(ValkeyFdwModifyState *fmstate, Datum value,
				 FmgrInfo *flinfo, const char *nullmsg, int *nitems)
{
	Datum	   *elements;
	bool	   *nulls;
	int16		typlen;
	bool		typbyval;
	char		typalign;
	char	  **vals;

	get_typlenbyvalalign(fmstate->array_elem_type,
						 &typlen, &typbyval, &typalign);

	deconstruct_array(DatumGetArrayTypeP(value),
					  fmstate->array_elem_type, typlen, typbyval,
					  typalign, &elements, &nulls,
					  nitems);

	if (*nitems == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot store empty list in a Valkey table")
				 ));

	if (fmstate->table_type == PG_VALKEY_HASH_TABLE && *nitems % 2 != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot decompose odd number of items into a Valkey hash")
				 ));

	vals = palloc(*nitems * sizeof(char *));

	for (int i = 0; i < *nitems; i++)
	{
		if (nulls[i])
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("%s", nullmsg)));

		vals[i] = OutputFunctionCall(flinfo, elements[i]);
	}

	return vals;
}

/*
 * Is this row already present in a singleton key table?
 *
 * Not for list tables, as their elements don't have to be unique.
 */
static bool
valkeySingletonHas(ValkeyFdwModifyState *fmstate, const char *message,
				   const char *arg, const char *member)
{
	ValkeyConn *conn = fmstate->conn;
	char	   *key = fmstate->singleton_key;
	valkeyReply *reply = NULL;
	bool		found;

	switch (fmstate->table_type)
	{
		case PG_VALKEY_SCALAR_TABLE:
			reply = valkeyExecChecked(conn, message, arg, "EXISTS %s", key);
			break;
		case PG_VALKEY_HASH_TABLE:
			reply = valkeyExecChecked(conn, message, arg, "HEXISTS %s %s",
									  key, member);
			break;
		case PG_VALKEY_SET_TABLE:
			reply = valkeyExecChecked(conn, message, arg, "SISMEMBER %s %s",
									  key, member);
			break;
		case PG_VALKEY_ZSET_TABLE:
			/* rank, or nil */
			reply = valkeyExecChecked(conn, message, arg, "ZRANK %s %s",
									  key, member);
			break;
		case PG_VALKEY_LIST_TABLE:
			return false;
	}

	if (fmstate->table_type == PG_VALKEY_ZSET_TABLE)
		found = reply->type != VALKEY_REPLY_NIL;
	else
		found = reply->type != VALKEY_REPLY_INTEGER || reply->integer != 0;
	freeReplyObject(reply);

	return found;
}

static bool
valkeyKeyExists(ValkeyConn *conn, const char *message, const char *arg,
				const char *key)
{
	valkeyReply *reply;
	bool		found;

	reply = valkeyExecChecked(conn, message, arg, "EXISTS %s", key);
	found = reply->type != VALKEY_REPLY_INTEGER || reply->integer != 0;
	freeReplyObject(reply);

	return found;
}

static TupleTableSlot *
valkeyExecForeignInsert(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot)
{
	ValkeyFdwModifyState *fmstate =
	(ValkeyFdwModifyState *) rinfo->ri_FdwState;
	ValkeyConn *conn = fmstate->conn;
	valkeyReply *reply = NULL;
	bool		isnull;
	Datum		key;
	char	   *keyval;

#ifdef DEBUG
	elog(NOTICE, "valkeyExecForeignInsert");
#endif

	key = slot_getattr(slot, 1, &isnull);
	if (isnull)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot insert NULL into a Valkey table")
				 ));
	keyval = OutputFunctionCall(&fmstate->p_flinfo[0], key);

	if (fmstate->singleton_key)
	{
		const char *message = "cannot insert value for key %s";
		char	   *table_key = fmstate->singleton_key;
		char	   *extraval = NULL;	/* hash value or zset priority */

		if (valkeySingletonHas(fmstate, "failed checking key existence", NULL,
							   keyval))
			ereport(ERROR,
					(errcode(ERRCODE_UNIQUE_VIOLATION),
					 errmsg("key already exists: %s",
							fmstate->table_type == PG_VALKEY_SCALAR_TABLE ?
							table_key : keyval)));

		/* if OK add the value using SET / HSET / SADD / ZADD / RPUSH */

		/* get the second value for appropriate table types */

		if (fmstate->table_type == PG_VALKEY_ZSET_TABLE ||
			fmstate->table_type == PG_VALKEY_HASH_TABLE)
		{
			Datum		extra;

			extra = slot_getattr(slot, 2, &isnull);
			if (isnull)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot insert NULL into a Valkey table")
						 ));
			extraval = OutputFunctionCall(&fmstate->p_flinfo[1], extra);
		}

		switch (fmstate->table_type)
		{
			case PG_VALKEY_SCALAR_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "SET %s %s",
										  table_key, keyval);
				break;
			case PG_VALKEY_SET_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "SADD %s %s",
										  table_key, keyval);
				break;
			case PG_VALKEY_LIST_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "RPUSH %s %s",
										  table_key, keyval);
				break;
			case PG_VALKEY_HASH_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "HSET %s %s %s",
										  table_key, keyval, extraval);
				break;
			case PG_VALKEY_ZSET_TABLE:

				/*
				 * score comes BEFORE value in ZADD, which seems slightly
				 * perverse
				 */
				reply = valkeyExecChecked(conn, message, keyval, "ZADD %s %s %s",
										  table_key, extraval, keyval);
				break;
		}
		freeReplyObject(reply);
	}
	else
	{
		/*
		 * not a singleton key table
		 *
		 */

		Datum		value;
		bool		is_array = fmstate->array_elem_type != InvalidOid;

		value = slot_getattr(slot, 2, &isnull);

		if (isnull)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot insert NULL into a Valkey table")
					 ));

		if (is_array && fmstate->table_type == PG_VALKEY_SCALAR_TABLE)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot insert array into into a Valkey scalar table")
					 ));
		else if (!is_array && fmstate->table_type != PG_VALKEY_SCALAR_TABLE)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot insert into this type of Valkey table - needs an array")
					 ));

		/* make sure the key has the right prefix, if any */
		if (fmstate->keyprefix &&
			strncmp(keyval, fmstate->keyprefix,
					strlen(fmstate->keyprefix)) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("key '%s' does not match table key prefix '%s'",
							keyval, fmstate->keyprefix)
					 ));

		if (valkeyKeyExists(conn, "failed checking key existence", NULL, keyval))
			ereport(ERROR,
					(errcode(ERRCODE_UNIQUE_VIOLATION),
					 errmsg("key already exists: %s", keyval)));

		/* if OK add values using SET / HSET / SADD / ZADD / RPUSH */

		if (fmstate->table_type == PG_VALKEY_SCALAR_TABLE)
		{
			/* everything else will be an array */
			freeReplyObject(valkeyExecChecked(conn, "could not add key %s", keyval,
											  "SET %s %s", keyval,
											  OutputFunctionCall(&fmstate->p_flinfo[1],
																 value)));
		}
		else
		{
			int			nitems;
			char	  **vals;

			vals = valkeyArrayItems(fmstate, value, &fmstate->p_flinfo[1],
									"cannot insert NULL into a Valkey table",
									&nitems);
			valkeyStoreArray(fmstate, keyval, vals, nitems);
		}

		/* if it's a keyset organized table, add key to keyset using SADD */

		if (fmstate->keyset)
			freeReplyObject(valkeyExecChecked(conn,
											  "could not add keyset element %s",
											  keyval, "SADD %s %s",
											  fmstate->keyset, keyval));
	}
	return slot;
}

static TupleTableSlot *
valkeyExecForeignDelete(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot)
{
	ValkeyFdwModifyState *fmstate =
	(ValkeyFdwModifyState *) rinfo->ri_FdwState;
	ValkeyConn *conn = fmstate->conn;
	const char *message = "failed to delete key %s";
	valkeyReply *reply = NULL;
	bool		isNull;
	Datum		datum;
	char	   *keyval;

#ifdef DEBUG
	elog(NOTICE, "valkeyExecForeignDelete");
#endif

	/* Get the key that was passed up as a resjunk column */
	datum = ExecGetJunkAttribute(planSlot,
								 fmstate->keyAttno,
								 &isNull);

	keyval = OutputFunctionCall(&fmstate->p_flinfo[0], datum);

	/* elog(NOTICE,"deleting keyval %s",keyval); */

	if (fmstate->singleton_key)
	{
		switch (fmstate->table_type)
		{
			case PG_VALKEY_SCALAR_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "DEL %s",
										  fmstate->singleton_key);
				break;
			case PG_VALKEY_SET_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "SREM %s %s",
										  fmstate->singleton_key, keyval);
				break;
			case PG_VALKEY_HASH_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "HDEL %s %s",
										  fmstate->singleton_key, keyval);
				break;
			case PG_VALKEY_ZSET_TABLE:
				reply = valkeyExecChecked(conn, message, keyval, "ZREM %s %s",
										  fmstate->singleton_key, keyval);
				break;
			default:
				/* Note: List table has already generated an error */
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("delete not supported for this type of table")
						 ));
		}
	}
	else	/* not a singleton */
	{
		/* use DEL regardless of table type */
		reply = valkeyExecChecked(conn, message, keyval, "DEL %s", keyval);
	}
	freeReplyObject(reply);

	if (fmstate->keyset)
		freeReplyObject(valkeyExecChecked(conn,
										  "failed to delete keyset element %s",
										  keyval, "SREM %s %s",
										  fmstate->keyset, keyval));

	return slot;
}

/* Copy the string in a reply, which is nil if the row has just vanished. */
static char *
valkeyReplyString(valkeyReply *reply, const char *key)
{
	if (reply->type != VALKEY_REPLY_STRING)
	{
		freeReplyObject(reply);
		ereport(ERROR,
				(errcode(ERRCODE_FDW_UNABLE_TO_CREATE_EXECUTION),
				 errmsg("key no longer exists: %s", key)));
	}
	return pstrdup(reply->str);
}

static TupleTableSlot *
valkeyExecForeignUpdate(EState *estate,
					   ResultRelInfo *rinfo,
					   TupleTableSlot *slot,
					   TupleTableSlot *planSlot)
{
	ValkeyFdwModifyState *fmstate =
	(ValkeyFdwModifyState *) rinfo->ri_FdwState;
	ValkeyConn *conn = fmstate->conn;
	char	   *table_key = fmstate->singleton_key;
	valkeyReply *reply;
	Datum		datum;
	char	   *keyval;
	char	   *newkey;
	char	   *newval = NULL;
	char	  **array_vals = NULL;
	bool		isNull;
	ListCell   *lc = NULL;
	int			flslot = 1;
	int			nitems = 0;

#ifdef DEBUG
	elog(NOTICE, "valkeyExecForeignUpdate");
#endif

	/* Get the key that was passed up as a resjunk column */
	datum = ExecGetJunkAttribute(planSlot,
								 fmstate->keyAttno,
								 &isNull);

	keyval = OutputFunctionCall(&fmstate->p_flinfo[0], datum);

	newkey = keyval;

	Assert(keyval != NULL);

	/* extract the updated values */
	foreach(lc, fmstate->target_attrs)
	{
		int			attnum = lfirst_int(lc);

		datum = slot_getattr(slot, attnum, &isNull);

		if (isNull)
			elog(ERROR, "NULL update not supported");

		if (attnum == 1)
		{
			newkey = OutputFunctionCall(&fmstate->p_flinfo[flslot], datum);
		}
		else if (fmstate->singleton_key ||
				 fmstate->table_type == PG_VALKEY_SCALAR_TABLE)
		{
			/*
			 * non-singleton scalar value, or singleton hash value, or
			 * singleton zset priority.
			 */
			newval = OutputFunctionCall(&fmstate->p_flinfo[flslot], datum);
		}
		else
		{
			/*
			 * must be a non-singleton non-scalar table. so it must be an
			 * array.
			 */
			array_vals = valkeyArrayItems(fmstate, datum,
										  &fmstate->p_flinfo[flslot],
										  "cannot set NULL in a Valkey table",
										  &nitems);
		}

		flslot++;
	}

	/* now we have all the data we need */

	/* if newkey = keyval then we're not updating the key */

	if (strcmp(keyval, newkey) != 0)
	{
		bool		exists;

		/*
		 * Make sure the new key doesn't exist. For a singleton scalar the
		 * "key" is really the value, so there is nothing to check.
		 */
		if (!fmstate->singleton_key)
			exists = valkeyKeyExists(conn, "failed checking key existence %s",
									 newkey, newkey);
		else if (fmstate->table_type != PG_VALKEY_SCALAR_TABLE)
			exists = valkeySingletonHas(fmstate,
										"failed checking key existence %s",
										newkey, newkey);
		else
			exists = false;

		if (exists)
			ereport(ERROR,
					(errcode(ERRCODE_UNIQUE_VIOLATION),
					 errmsg("key already exists: %s", newkey)));

		if (!fmstate->singleton_key)
		{
			if (fmstate->keyprefix && strncmp(fmstate->keyprefix, newkey,
											strlen(fmstate->keyprefix)) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_UNIQUE_VIOLATION),
					  errmsg("key prefix condition violation: %s", newkey)));

			valkeyRenameKey(conn, keyval, newkey);

			if (newval && fmstate->table_type == PG_VALKEY_SCALAR_TABLE)
				freeReplyObject(valkeyExecChecked(conn, "upating key %s", newkey,
												  "SET %s %s", newkey, newval));

			if (fmstate->keyset)
			{
				freeReplyObject(valkeyExecChecked(conn,
												  "deleting keyset element %s",
												  keyval, "SREM %s %s",
												  fmstate->keyset, keyval));
				freeReplyObject(valkeyExecChecked(conn,
												  "adding keyset element %s",
												  newkey, "SADD %s %s",
												  fmstate->keyset, newkey));
			}
		}
		else	/* is a singleton */
		{
			switch (fmstate->table_type)
			{
				case PG_VALKEY_SCALAR_TABLE:
					freeReplyObject(valkeyExecChecked(conn, "setting value %s",
													  newkey, "SET %s %s",
													  table_key, newkey));
					break;
				case PG_VALKEY_SET_TABLE:
					freeReplyObject(valkeyExecChecked(conn, "removing value %s",
													  keyval, "SREM %s %s",
													  table_key, keyval));
					freeReplyObject(valkeyExecChecked(conn, "setting value %s",
													  newkey, "SADD %s %s",
													  table_key, newkey));
					break;
				case PG_VALKEY_ZSET_TABLE:
					if (!newval)
					{
						/* keep the priority */
						reply = valkeyExecChecked(conn, "getting score for key %s",
												  keyval, "ZSCORE %s %s",
												  table_key, keyval);
						newval = valkeyReplyString(reply, keyval);
						freeReplyObject(reply);
					}
					freeReplyObject(valkeyExecChecked(conn,
													  "removing set element %s",
													  keyval, "ZREM %s %s",
													  table_key, keyval));
					freeReplyObject(valkeyExecChecked(conn, "setting element %s",
													  newkey, "ZADD %s %s %s",
													  table_key, newval, newkey));
					break;
				case PG_VALKEY_HASH_TABLE:
					if (!newval)
					{
						/* keep the value */
						reply = valkeyExecChecked(conn, "fetching value for key %s",
												  keyval, "HGET %s %s",
												  table_key, keyval);
						newval = valkeyReplyString(reply, keyval);
						freeReplyObject(reply);
					}
					freeReplyObject(valkeyExecChecked(conn,
													  "removing hash element %s",
													  keyval, "HDEL %s %s",
													  table_key, keyval));
					freeReplyObject(valkeyExecChecked(conn,
													  "adding hash element %s",
													  newkey, "HSET %s %s %s",
													  table_key, newkey, newval));
					break;
				default:
					break;
			}
		}
	}							/* no key update */
	else if (newval)
	{
		if (!fmstate->singleton_key)
		{
			Assert(fmstate->table_type == PG_VALKEY_SCALAR_TABLE);
			reply = valkeyExecChecked(conn, "setting key %s", keyval,
									  "SET %s %s", keyval, newval);
		}
		else if (fmstate->table_type == PG_VALKEY_ZSET_TABLE)
			reply = valkeyExecChecked(conn, "setting key %s", keyval,
									  "ZADD %s %s %s", table_key, newval, keyval);
		else if (fmstate->table_type == PG_VALKEY_HASH_TABLE)
			reply = valkeyExecChecked(conn, "setting key %s", keyval,
									  "HSET %s %s %s", table_key, keyval, newval);
		else
			elog(ERROR, "impossible update");		/* should not happen */

		freeReplyObject(reply);
	}

	if (array_vals)
	{
		Assert(!fmstate->singleton_key);

		freeReplyObject(valkeyExecChecked(conn, "could not delete key %s", newkey,
										  "DEL %s", newkey));
		valkeyStoreArray(fmstate, newkey, array_vals, nitems);
	}

	return slot;
}

static void
valkeyEndForeignModify(EState *estate,
					  ResultRelInfo *rinfo)
{
	ValkeyFdwModifyState *fmstate = (ValkeyFdwModifyState *) rinfo->ri_FdwState;

#ifdef DEBUG
	elog(NOTICE, "valkeyEndForeignModify");
#endif

	/* there is no connection if this is just an EXPLAIN */
	if (fmstate && fmstate->conn)
		valkeyDisconnect(fmstate->conn);
}
