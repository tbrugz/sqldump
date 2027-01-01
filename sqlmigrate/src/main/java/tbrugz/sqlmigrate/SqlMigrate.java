package tbrugz.sqlmigrate;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.naming.NamingException;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import tbrugz.sqldiff.model.SchemaDiff;
import tbrugz.sqldump.datadump.DataDumpUtils;
import tbrugz.sqldump.sqlrun.def.Importer;
import tbrugz.sqldump.sqlrun.tokenzr.Tokenizer;
import tbrugz.sqldump.sqlrun.tokenzr.TokenizerStrategy;
import tbrugz.sqldump.sqlrun.tokenzr.TokenizerUtil;
import tbrugz.sqldump.util.ConnectionUtil;
import tbrugz.sqldump.util.ParametrizedProperties;
import tbrugz.sqldump.util.Utils;
import tbrugz.sqlmigrate.util.ImporterUtils;
import tbrugz.sqlmigrate.util.SchemaUtils;

public class SqlMigrate extends BaseExecutor {

	static final Log log = LogFactory.getLog(SqlMigrate.class);

	static final String PROPERTIES_FILENAME = "sqlmigrate.properties";
	//static final String CONN_PROPS_PREFIX = "sqlmigrate";
	static final String PRODUCT_NAME = "sqlmigrate";

	public static final String PROP_ACTION = PRODUCT_NAME + "." + "action";
	public static final String PROP_MIGRATION_TABLE = PRODUCT_NAME + "." + "migration-table";
	public static final String PROP_MIGRATION_TABLE_SCHEMA = PRODUCT_NAME + "." + "schema-name";
	public static final String PROP_MIGRATIONS_DIR = PRODUCT_NAME + "." + "migrations-dir";
	public static final String PROP_MIGRATIONS_DIR_RECURSIVE = PRODUCT_NAME + "." + "migrations-dir.recursive";
	public static final String PROP_REPEATABLE_MIGRATIONS_DIR = PRODUCT_NAME + "." + "repeatable-migrations-dir";
	public static final String PROP_REPEATABLE_MIGRATIONS_DIR_RECURSIVE = PRODUCT_NAME + "." + "repeatable-migrations-dir.recursive";
	public static final String PROP_BASELINE = PRODUCT_NAME + "." + "baseline";
	public static final String PROP_BASELINE_REPEATABLES = PRODUCT_NAME + "." + "baseline-repeatables";
	public static final String PROP_BASELINE_VERSION = PRODUCT_NAME + "." + "baseline-version";
	public static final String PROP_TARGET_VERSION = PRODUCT_NAME + "." + "target-version";
	public static final String PROP_MAX_MIGRATIONS = PRODUCT_NAME + "." + "max-migrations";
	public static final String PROP_VALIDATE_ON_MIGRATE = PRODUCT_NAME + "." + "validate-on-migrate";
	public static final String PROP_ALLOW_OUT_OF_ORDER = PRODUCT_NAME + "." + "allow-out-of-order";
	public static final String PROP_REPAIR_CHECKSUMS = PRODUCT_NAME + "." + "repair-checksums";
	public static final String PROP_REPAIR_SCRIPT_NAMES = PRODUCT_NAME + "." + "repair-script-names";
	public static final String PROP_REPAIR_REMOVE_MISSING = PRODUCT_NAME + "." + "repair-remove-missing";
	public static final String PROP_REPAIR_VERSIONS = PRODUCT_NAME + "." + "repair-versions";
	public static final String PROP_REPAIR_RELEASE_LOCK = PRODUCT_NAME + "." + "repair-release-lock";
	public static final String PROP_USE_LOCK = PRODUCT_NAME + "." + "use-lock";
	public static final String PROP_LOCK_TABLE = PRODUCT_NAME + "." + "lock-table";
	public static final String PROP_LOCK_WAIT_SECONDS = PRODUCT_NAME + "." + "lock-wait-seconds";
	public static final String PROP_INSTALLED_BY = PRODUCT_NAME + "." + "installed-by";
	public static final String PROP_REPLACE_PLACEHOLDERS = PRODUCT_NAME + "." + "replace-placeholders";
	public static final String PROP_PLACEHOLDERS_FAIL_ON_UNRESOLVED = PRODUCT_NAME + "." + "replace-placeholders.fail-on-unresolved";
	public static final String PROP_CHARSET = PRODUCT_NAME + "." + "scripts-charset";

	static final String DEFAULT_MIGRATION_TABLE = "SQLMIGRATE_HISTORY"; //"sqlmigrate_history"; //"sqlm_changelog";
	static final String DEFAULT_LOCK_TABLE = "SQLMIGRATE_LOCK";
	static final String DEFAULT_MIGRATIONS_DIR = ".";
	static final String DEFAULT_REPEATABLE_MIGRATIONS_DIR = null;

	static final String BASELINE_REPEATABLES_ALL = "all";
	static final String BASELINE_REPEATABLES_NONE = "none";
	
	public enum MigrateAction {
		SETUP,
		SETUP_AND_MIGRATE,
		STATUS,
		MIGRATE,
		VALIDATE,
		REPAIR,
		UNDO,
		;

		//static final String SETUP_PLUS_MIGRATE = "setup+migrate";
		static final String STR_SETUP_AND_MIGRATE = "setup-and-migrate";
		
		public static MigrateAction get(String value) {
			if(STR_SETUP_AND_MIGRATE.equals(value)) {
				return SETUP_AND_MIGRATE;
			}
			return MigrateAction.valueOf(value.toUpperCase());
		}

		/*
		public String lower() {
			return this.toString().toLowerCase();
		}

		public String cmd() {
			if(this==SETUP_AND_MIGRATE) {
				return "setup-and-migrate";
			}
			return this.toString().toLowerCase();
		}
		*/
	}

	/*
	public static final String ACTION_SETUP = MigrateAction.SETUP.lower();
	public static final String ACTION_SETUP_AND_MIGRATE = MigrateAction.SETUP_AND_MIGRATE.lower();
	public static final String ACTION_STATUS = MigrateAction.STATUS.lower();
	public static final String ACTION_MIGRATE = MigrateAction.MIGRATE.lower();
	*/

	static final boolean getChecksumForVersionedScripts = true;
	static final boolean DEFAULT_VALIDATE_ON_MIGRATE = true;
	static final boolean DEFAULT_ALLOW_OUT_OF_ORDER = false;
	static final boolean DEFAULT_REPAIR_CHECKSUMS = true;
	static final boolean DEFAULT_REPAIR_SCRIPT_NAMES = true;
	static final boolean DEFAULT_REPAIR_REMOVE_MISSING = false;
	static final boolean DEFAULT_REPAIR_RELEASE_LOCK = false;
	static final boolean DEFAULT_USE_LOCK = false;
	static final boolean DEFAULT_RECURSIVE = false;
	static final boolean DEFAULT_REPLACE_PLACEHOLDERS = false;
	static final boolean DEFAULT_FAIL_ON_UNRESOLVED_PLACEHOLDERS = true;
	static final int DEFAULT_LOCK_WAIT_SECONDS = 0;
	static final long LOCK_POLL_INTERVAL_MS = 250L;
	static final int MAX_INSTALLED_BY_LEN = 100;
	static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([^}]+)\\}");
	
	// common properties
	MigrateAction action = null;
	String migrationsSchemaName = null;
	String migrationsTable = DEFAULT_MIGRATION_TABLE;
	List<String> versionedMigrationsDirs = null;
	List<String> repeatableMigrationsDirs = null;
	boolean migrationsDirRecursive = DEFAULT_RECURSIVE;
	boolean repeatableMigrationsDirRecursive = DEFAULT_RECURSIVE;
	String charset = DataDumpUtils.CHARSET_UTF8;
	
	// setup/baseline properties
	boolean baseline = false;
	String baselineVersion = null;
	String baselineRepeatables = null;

	// migrate properties
	String targetVersion = null;
	Integer maxMigrations = null;
	boolean validateOnMigrate = DEFAULT_VALIDATE_ON_MIGRATE;
	boolean allowOutOfOrder = DEFAULT_ALLOW_OUT_OF_ORDER;

	// repair properties
	boolean repairChecksums = DEFAULT_REPAIR_CHECKSUMS;
	boolean repairScriptNames = DEFAULT_REPAIR_SCRIPT_NAMES;
	boolean repairRemoveMissing = DEFAULT_REPAIR_REMOVE_MISSING;
	List<String> repairVersions = null;
	boolean repairReleaseLock = DEFAULT_REPAIR_RELEASE_LOCK;

	// lock properties
	boolean useLock = DEFAULT_USE_LOCK;
	String lockTable = DEFAULT_LOCK_TABLE;
	int lockWaitSeconds = DEFAULT_LOCK_WAIT_SECONDS;

	// audit properties
	String installedBy = null;
	boolean installedBySet = false;

	// placeholder properties
	boolean replacePlaceholders = DEFAULT_REPLACE_PLACEHOLDERS;
	boolean failOnUnresolvedPlaceholders = DEFAULT_FAIL_ON_UNRESOLVED_PLACEHOLDERS;

	@Override
	public Log getLogger() {
		return log;
	}

	@Override
	public String getProductName() {
		return PRODUCT_NAME;
	}

	@Override
	public String getPropertiesFilename() {
		return PROPERTIES_FILENAME;
	}

	@Override
	public String getPropertiesPrefix() {
		return PRODUCT_NAME;
	}

	//@Override
	//protected void init(Connection c) {
	//}
	
	/*
	@Override
	protected String[] preprocessArgs(String[] args) {
		// if args[i]==action, then set action, remove arg from array
		return super.preprocessArgs(args);
	}
	*/
	
	@Override
	protected void postProcessArgs(List<String> xtraArgs) {
		for(String arg: xtraArgs) {
			if(action!=null) {
				throw new IllegalArgumentException("Illegal argument '"+arg+"'. Action '"+action+"' already set");
			}
			try {
				action = MigrateAction.get(arg);
			}
			catch(IllegalArgumentException e) {
				throw new IllegalArgumentException("unknown action '"+arg+"'", e);
			}
		}
		/*if(xtraArgs.size()>0) {
			CLIProcessor.throwUnknownArgException(xtraArgs.get(0));
		}*/
	}
	
	@Override
	public void procProperties() {
		String actionStr = papp.getProperty(PROP_ACTION);
		if(actionStr!=null) {
			if(action==null) {
				try {
					action = MigrateAction.get(actionStr);
				}
				catch(IllegalArgumentException e) {
					throw new IllegalArgumentException("unknown action '"+actionStr+"'", e);
				}
			}
			else {
				throw new IllegalArgumentException("action '"+action+"' already set [prop '"+PROP_ACTION+"' = '"+actionStr+"']");
			}
		}
		migrationsTable = papp.getProperty(PROP_MIGRATION_TABLE, DEFAULT_MIGRATION_TABLE);
		migrationsSchemaName = papp.getProperty(PROP_MIGRATION_TABLE_SCHEMA);
		versionedMigrationsDirs = Utils.getStringListFromProp(papp, PROP_MIGRATIONS_DIR, ",");
		if(versionedMigrationsDirs==null || versionedMigrationsDirs.isEmpty()) {
			versionedMigrationsDirs = Collections.singletonList(DEFAULT_MIGRATIONS_DIR);
		}
		repeatableMigrationsDirs = Utils.getStringListFromProp(papp, PROP_REPEATABLE_MIGRATIONS_DIR, ",");
		if(repeatableMigrationsDirs!=null && repeatableMigrationsDirs.isEmpty()) {
			repeatableMigrationsDirs = null;
		}
		migrationsDirRecursive = Utils.getPropBool(papp, PROP_MIGRATIONS_DIR_RECURSIVE, DEFAULT_RECURSIVE);
		repeatableMigrationsDirRecursive = Utils.getPropBool(papp, PROP_REPEATABLE_MIGRATIONS_DIR_RECURSIVE, migrationsDirRecursive);
		baseline = Utils.getPropBool(papp, PROP_BASELINE, false);
		baselineRepeatables = papp.getProperty(PROP_BASELINE_REPEATABLES);
		baselineVersion = papp.getProperty(PROP_BASELINE_VERSION);
		targetVersion = papp.getProperty(PROP_TARGET_VERSION);
		maxMigrations = Utils.getPropInt(papp, PROP_MAX_MIGRATIONS);
		if(maxMigrations!=null && maxMigrations < 0) {
			throw new IllegalArgumentException("Invalid '"+PROP_MAX_MIGRATIONS+"' value (must be >= 0): "+maxMigrations);
		}
		validateOnMigrate = Utils.getPropBool(papp, PROP_VALIDATE_ON_MIGRATE, DEFAULT_VALIDATE_ON_MIGRATE);
		allowOutOfOrder = Utils.getPropBool(papp, PROP_ALLOW_OUT_OF_ORDER, DEFAULT_ALLOW_OUT_OF_ORDER);
		repairChecksums = Utils.getPropBool(papp, PROP_REPAIR_CHECKSUMS, DEFAULT_REPAIR_CHECKSUMS);
		repairScriptNames = Utils.getPropBool(papp, PROP_REPAIR_SCRIPT_NAMES, DEFAULT_REPAIR_SCRIPT_NAMES);
		repairRemoveMissing = Utils.getPropBool(papp, PROP_REPAIR_REMOVE_MISSING, DEFAULT_REPAIR_REMOVE_MISSING);
		repairVersions = Utils.getStringListFromProp(papp, PROP_REPAIR_VERSIONS, ",");
		repairReleaseLock = Utils.getPropBool(papp, PROP_REPAIR_RELEASE_LOCK, DEFAULT_REPAIR_RELEASE_LOCK);
		useLock = Utils.getPropBool(papp, PROP_USE_LOCK, DEFAULT_USE_LOCK);
		lockTable = papp.getProperty(PROP_LOCK_TABLE, DEFAULT_LOCK_TABLE);
		Integer lockWaitSecProp = Utils.getPropInt(papp, PROP_LOCK_WAIT_SECONDS);
		if(lockWaitSecProp!=null) {
			if(lockWaitSecProp < 0) {
				throw new IllegalArgumentException("Invalid '"+PROP_LOCK_WAIT_SECONDS+"' value (must be >= 0): "+lockWaitSecProp);
			}
			lockWaitSeconds = lockWaitSecProp;
		}
		String installedByProp = papp.getProperty(PROP_INSTALLED_BY);
		if(installedByProp!=null) {
			installedBySet = true;
			String trimmed = installedByProp.trim();
			installedBy = trimmed.isEmpty() ? null : trimmed;
		}
		replacePlaceholders = Utils.getPropBool(papp, PROP_REPLACE_PLACEHOLDERS, DEFAULT_REPLACE_PLACEHOLDERS);
		failOnUnresolvedPlaceholders = Utils.getPropBool(papp, PROP_PLACEHOLDERS_FAIL_ON_UNRESOLVED, DEFAULT_FAIL_ON_UNRESOLVED_PLACEHOLDERS);
		charset = papp.getProperty(PROP_CHARSET, DataDumpUtils.CHARSET_UTF8);
	}
	
	@Override
	protected void initCheck() {
		if(action==null) {
			throw new IllegalStateException("action not set");
		}
	}

	public static void main(String[] args) throws ClassNotFoundException, IOException, SQLException, NamingException, IllegalStateException {
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(args, null, null);
	}
	
	@Override
	protected void doIt() {
		try {
			switch (action) {
			case SETUP:
				doSetup();
				break;
			case STATUS:
				doStatus();
				break;
			case MIGRATE:
				doMigrate();
				break;
			case SETUP_AND_MIGRATE:
				doSetupAndMigrate();
				break;
			case VALIDATE:
				doValidate();
				break;
			case REPAIR:
				doRepair();
				break;
			case UNDO:
				doUndo();
				break;
			default:
				break;
			}
			//quietRollback();
		} catch (IOException | SQLException e) {
			log.error("doIt: Error: "+e, e);
			throw new RuntimeException(e);
		}
	}
	
	/*void quietRollback() {
		try {
			if(conn.getAutoCommit()) { return; }
			conn.rollback();
		} catch (SQLException e) {
			log.warn("error in rollback(): "+e, e);
		}
	}*/

	String dryRunRemark() {
		if(isDryRun()) {
			return " [dry-run active]";
		}
		return "";
	}
	
	String qualifiedTableName(String table) {
		return (migrationsSchemaName!=null?migrationsSchemaName+".":"") + table;
	}

	List<Migration> listFsVersionedMigrations(boolean getChecksum) throws IOException {
		log.info("grabbing migrations from: "+versionedMigrationsDirs+(migrationsDirRecursive?" [recursive]":""));
		return MigrationIO.listMigrationsFromLocations(versionedMigrationsDirs, MigrationIO.MigrationType.VERSIONED, getChecksum, migrationsDirRecursive);
	}

	List<Migration> listFsUndoMigrations(boolean getChecksum) throws IOException {
		return MigrationIO.listMigrationsFromLocations(versionedMigrationsDirs, MigrationIO.MigrationType.UNDO, getChecksum, migrationsDirRecursive);
	}

	List<Migration> listFsRepeatableMigrations(boolean getChecksum) throws IOException {
		log.info("grabbing repeatable migrations from: "+repeatableMigrationsDirs+(repeatableMigrationsDirRecursive?" [recursive]":""));
		return MigrationIO.listMigrationsFromLocations(repeatableMigrationsDirs, MigrationIO.MigrationType.REPEATABLE, getChecksum, repeatableMigrationsDirRecursive);
	}

	String resolveInstalledBy() {
		String user;
		if(installedBySet) {
			user = installedBy;
		}
		else {
			user = null;
			try {
				String dbUser = conn.getMetaData().getUserName();
				if(dbUser!=null && !dbUser.trim().isEmpty()) {
					user = dbUser.trim();
				}
			}
			catch(SQLException e) {
				log.debug("could not resolve DB user name: "+e);
			}
			if(user==null) {
				String osUser = System.getProperty("user.name");
				if(osUser!=null && !osUser.trim().isEmpty()) {
					user = osUser.trim();
				}
			}
		}
		if(user!=null && user.length() > MAX_INSTALLED_BY_LEN) {
			user = user.substring(0, MAX_INSTALLED_BY_LEN);
		}
		return user;
	}

	static String createLockOwner() {
		String user = System.getProperty("user.name", "unknown");
		String host = "unknown";
		try {
			host = InetAddress.getLocalHost().getHostName();
		}
		catch(UnknownHostException e) {
			log.debug("could not resolve local host name: "+e);
		}
		String uid = UUID.randomUUID().toString().substring(0, 8);
		String owner = user + "@" + host + ":" + uid;
		if(owner.length() > 255) {
			owner = owner.substring(0, 255);
		}
		return owner;
	}

	String acquireLock() throws SQLException {
		MigrationLockDao lockDao = new MigrationLockDao(migrationsSchemaName, lockTable);
		String owner = createLockOwner();
		long deadline = System.currentTimeMillis() + (lockWaitSeconds * 1000L);
		boolean waited = false;
		while(true) {
			if(lockDao.acquire(conn, owner)) {
				log.info("acquired migration lock ["+owner+"] on table '"+qualifiedTableName(lockTable)+"'");
				return owner;
			}
			long remaining = deadline - System.currentTimeMillis();
			if(remaining <= 0) {
				break;
			}
			if(!waited) {
				MigrationLockDao.LockInfo info = lockDao.getLockInfo(conn);
				log.info("migration lock on '"+qualifiedTableName(lockTable)+"' is held ["+info+"]; waiting up to "+lockWaitSeconds+"s...");
				waited = true;
			}
			try {
				Thread.sleep(Math.min(LOCK_POLL_INTERVAL_MS, remaining));
			}
			catch(InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
		}
		MigrationLockDao.LockInfo info = lockDao.getLockInfo(conn);
		String message = "could not acquire migration lock on table '"+qualifiedTableName(lockTable)+"'"
				+ (lockWaitSeconds > 0 ? " after "+lockWaitSeconds+"s" : "")
				+ (info!=null ? " [held by: "+info+"]" : "");
		log.error(message);
		if(failonerror) {
			throw new IllegalStateException(message);
		}
		return null;
	}

	void releaseLock(String owner) {
		MigrationLockDao lockDao = new MigrationLockDao(migrationsSchemaName, lockTable);
		try {
			boolean released = lockDao.release(conn, owner);
			if(released) {
				log.info("released migration lock ["+owner+"] on table '"+qualifiedTableName(lockTable)+"'");
			}
			else {
				log.warn("migration lock ["+owner+"] was not found on table '"+qualifiedTableName(lockTable)+"' (already released)");
			}
		}
		catch(SQLException e) {
			log.error("error releasing migration lock ["+owner+"] on table '"+qualifiedTableName(lockTable)+"': "+e, e);
		}
	}

	/*
	 * setup: create (if needed) the migration table
	 * only changes migration-table (and lock-table when use-lock=true)
	 * populate/baseline: populate migration table with scripts from migration dir as if they had already executed (optional param: baseline-version)
	 * dry-run: show if table would be created ; [populate/baseline] show scripts that would be populated 
	 */
	public void doSetup() throws IOException, SQLException {
		log.info(">> setup action"+dryRunRemark());
		SchemaDiff diff = SchemaUtils.diffModel(conn, migrationsSchemaName, migrationsTable);
		if(diff.getDiffListSize()>0) {
			log.info("diffs found [#"+diff.getDiffListSize()+"]");
			SchemaDiff.logInfo(diff);
			SchemaUtils.applySchemaDiff(diff, conn, !isDryRun());
		}
		else {
			log.info("no diffs to apply [diff.getDiffListSize() = "+diff.getDiffListSize()+"]");
		}
		if(useLock) {
			SchemaDiff lockDiff = SchemaUtils.diffLockModel(conn, migrationsSchemaName, lockTable);
			if(lockDiff.getDiffListSize()>0) {
				log.info("lock table diffs found [#"+lockDiff.getDiffListSize()+"]");
				SchemaDiff.logInfo(lockDiff);
				SchemaUtils.applySchemaDiff(lockDiff, conn, !isDryRun());
			}
			else {
				log.info("no lock table diffs to apply [lockDiff.getDiffListSize() = "+lockDiff.getDiffListSize()+"]");
			}
		}
		if(baseline || (baselineRepeatables != null)) {
			if(diff.getDiffListSize()>0 && isDryRun()) {
				log.warn("diffs found [diff.getDiffListSize() = "+diff.getDiffListSize()+"] & dry-run active (diffs not applied): can't baseline");
			}
			else {
				String lockOwner = null;
				if(useLock && !isDryRun()) {
					lockOwner = acquireLock();
					if(lockOwner==null) {
						ConnectionUtil.doRollbackIfNotAutocommit(conn);
						return;
					}
				}
				try {
					if(baseline) {
						doSetupBaseline();
					}
					if(baselineRepeatables!=null) {
						doSetupBaselineRepeatables();
					}
				}
				finally {
					if(lockOwner!=null) {
						releaseLock(lockOwner);
					}
				}
			}
		}
		ConnectionUtil.doRollbackIfNotAutocommit(conn);
	}
	
	@Override
	void end(boolean closeConnection) throws SQLException {
		super.end(closeConnection);
		action = null;
		migrationsSchemaName = null;
		migrationsTable = DEFAULT_MIGRATION_TABLE;
		versionedMigrationsDirs = null;
		repeatableMigrationsDirs = null;
		migrationsDirRecursive = DEFAULT_RECURSIVE;
		repeatableMigrationsDirRecursive = DEFAULT_RECURSIVE;
		charset = DataDumpUtils.CHARSET_UTF8;
		baseline = false;
		baselineVersion = null;
		baselineRepeatables = null;
		targetVersion = null;
		maxMigrations = null;
		validateOnMigrate = DEFAULT_VALIDATE_ON_MIGRATE;
		allowOutOfOrder = DEFAULT_ALLOW_OUT_OF_ORDER;
		repairChecksums = DEFAULT_REPAIR_CHECKSUMS;
		repairScriptNames = DEFAULT_REPAIR_SCRIPT_NAMES;
		repairRemoveMissing = DEFAULT_REPAIR_REMOVE_MISSING;
		repairVersions = null;
		repairReleaseLock = DEFAULT_REPAIR_RELEASE_LOCK;
		useLock = DEFAULT_USE_LOCK;
		lockTable = DEFAULT_LOCK_TABLE;
		lockWaitSeconds = DEFAULT_LOCK_WAIT_SECONDS;
		installedBy = null;
		installedBySet = false;
		replacePlaceholders = DEFAULT_REPLACE_PLACEHOLDERS;
		failOnUnresolvedPlaceholders = DEFAULT_FAIL_ON_UNRESOLVED_PLACEHOLDERS;
	}
	
	void doSetupBaseline() throws SQLException, FileNotFoundException, IOException {
		log.info(">> setup::baseline"+dryRunRemark());
		long initTime = System.currentTimeMillis();
		boolean removeMigsNotOnFs = true;
		DotVersion upperVersion = null;
		if(baselineVersion!=null) {
			upperVersion = DotVersion.getDotVersion(baselineVersion);
			log.info("baseline-version = "+upperVersion);
		}
		
		MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
		List<Migration> mds = md.listVersionedMigrations(conn);
		MigrationIO.sortMigrationsByVersion(mds);

		List<Migration> mios = listFsVersionedMigrations(getChecksumForVersionedScripts);
		MigrationIO.sortMigrationsByVersion(mios);

		boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
		boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
		if(hasDbDuplicates || hasFsDuplicates) {
			String message = "duplicated migration versions found "+
					"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+"]. can't proceed";
			log.error(message);
			if(failonerror) {
				throw new IllegalStateException(message);
			}
			return;
		}
		
		Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
		String auditUser = resolveInstalledBy();
		long countSaves = 0, countRemoves = 0, countUnchanged = 0, countIgnored = 0;
		// add or remove migrations to migrations table based on filesystem migrations & informed baseline
		for(Migration m: mios) {
			DotVersion fsmv = m.getVersion();
			if(upperVersion!=null && upperVersion.compareTo(fsmv) < 0) {
				if(vdb.contains(fsmv)) {
					if(!isDryRun()) {
						log.info("version '"+fsmv+"' greater than baseline-version '"+upperVersion+"' and in database. removing");
						md.removeByVersion(m, conn);
						//log.info("-- removed? "+removed);
					}
					else {
						log.info("version '"+fsmv+"' greater than baseline-version '"+upperVersion+"' and in database. would be removed [dry-run is true]");
					}
					countRemoves += 1;
				}
				else {
					log.info("version '"+fsmv+"' greater than baseline-version '"+upperVersion+"'");
					countIgnored += 1;
				}
			}
			else if(vdb.contains(fsmv)) {
				// db already has this migration, do nothing
				log.debug("migration "+m+" already in database. doing nothing");
				countUnchanged += 1;
			}
			else {
				if(!isDryRun()) {
					// insert/save migration
					m.setAuditInfo(new Timestamp(System.currentTimeMillis()), auditUser, 0L, Migration.STATUS_BASELINED);
					log.info("migration "+m+" will be inserted");
					md.save(m, conn);
				}
				else {
					log.info("migration "+m+" would be inserted [dry-run is true]");
				}
				countSaves += 1;
			}
		}
		
		// show (and remove) executed migrations with no filesystem correspondence
		long countRemoveNotOnFs = 0;
		Set<DotVersion> vio = MigrationIO.getVersionSet(mios);
		Set<DotVersion> vdb0 = MigrationIO.diffSets(vdb, vio);
		if(vdb0.size()>0) {
			log.warn(vdb0.size()+" executed migrations with no filesystem correspondence ["+vdb0+"]");
			if(removeMigsNotOnFs) {
				for(DotVersion v: vdb0) {
					Migration m = MigrationIO.getMigrationsFromVersion(mds, v).get(0);
					if(!isDryRun()) {
						log.debug("removing migration "+m);
						md.removeByVersion(m, conn);
					}
					else {
						log.debug("would remove migration "+m+" [dry-run is true]");
					}
					countRemoveNotOnFs++;
				}
			}
			log.info("removed "+countRemoveNotOnFs+" executed migrations with no filesystem correspondence");
		}
		
		if(!isDryRun() && (countSaves > 0 || countRemoves > 0 || countRemoveNotOnFs > 0)) {
			ConnectionUtil.doCommitIfNotAutocommit(conn);
		}
		/*else {
			ConnectionUtil.doRollbackIfNotAutocommit(conn);
		}*/
		log.info("baseline: migrations... #saved = "+countSaves +
				" ; #removed = "+countRemoves +
				" ; #unchanged = "+countUnchanged +
				" ; #ignored = "+countIgnored +
				" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
	}

	void doSetupBaselineRepeatables() throws SQLException, FileNotFoundException, IOException {
		log.info(">> setup::baseline-repeatables"+dryRunRemark());
		boolean removeNotFoundOnFs = false;
		long initTime = System.currentTimeMillis();
		long countSaves = 0, countRemoves = 0;
		MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);

		List<Migration> umd = md.listUnversionedMigrations(conn);
		MigrationIO.sortMigrationsByScript(umd);

		// none: remove all
		if(BASELINE_REPEATABLES_NONE.equals( baselineRepeatables )) {
			if(!isDryRun()) {
				log.info("removing all repeatable migrations...");
				countRemoves += md.removeAllUnversioned(conn);
			}
			else {
				log.info("would have removed all repeatable migrations...");
				countRemoves += umd.size();
			}
		}
		// all: insert all
		else if(BASELINE_REPEATABLES_ALL.equals( baselineRepeatables )) {
			List<Migration> umfs = listFsRepeatableMigrations(true);
			MigrationIO.sortMigrationsByScript(umfs);
			//XXX: check for duplicates... hasDuplicates?
			if(MigrationIO.hasDuplicatedScripts(umfs)) {
				String message = "duplicated repeatable migration scripts found "+MigrationIO.getDuplicatedScripts(umfs)+". can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}
			Set<String> sdb = MigrationIO.getScriptSet(umd);
			Set<String> sio = MigrationIO.getScriptSet(umfs);

			{
			Set<String> vdb0 = MigrationIO.diffSets(sdb, sio);
			// show/remove repeatables not found no FS
			if(vdb0.size()>0) {
				String message = vdb0.size()+" executed repeatable migrations with no filesystem correspondence";
				log.warn(message);
				if(removeNotFoundOnFs) {
					for(String script: vdb0) {
						Migration m = MigrationIO.getMigrationsFromScript(umd, script).get(0);
						if(!isDryRun()) {
							log.info("removing repeatable migration "+m);
							md.removeByScript(m, conn);
						}
						else {
							log.info("would have removed repeatable migration "+m);
						}
					}
				}
			}
			}
			
			{
			// insert pending migrations
			Set<String> pendingMigs = MigrationIO.diffSets(sio, sdb);
			if(pendingMigs.size()>0) {
				log.info(pendingMigs.size()+" pending repeatable migrations: "+pendingMigs);
				String auditUser = resolveInstalledBy();
				for(String script: pendingMigs) {
					Migration m = MigrationIO.getMigrationsFromScript(umfs, script).get(0);
					if(!isDryRun()) {
						m.setAuditInfo(new Timestamp(System.currentTimeMillis()), auditUser, 0L, Migration.STATUS_BASELINED);
						log.info("saving repeatable migration "+m);
						md.save(m, conn);
					}
					else {
						log.info("would have saved repeatable migration "+m);
					}
					countSaves++;
				}
			}
			}
		}
		else {
			String message = "Unknown '"+PROP_BASELINE_REPEATABLES+"' value: "+baselineRepeatables;
			log.error(message);
			throw new IllegalArgumentException(message);
		}

		if(!isDryRun() && (countSaves > 0 || countRemoves > 0)) {
			ConnectionUtil.doCommitIfNotAutocommit(conn);
		}

		log.info("baseline-repeatables: migrations... #saved = "+countSaves +
				" ; #removed = "+countRemoves +
				//" ; #unchanged = "+countUnchanged +
				//" ; #ignored = "+countIgnored +
				" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
	}

	/*
	 * show if migration table is present
	 * show executed & pending migrations
	 * does not perform any change in database (dry-run has no effect)
	 */
	public void doStatus() throws SQLException, FileNotFoundException, IOException {
		log.info(">> status action");
		
		// check if table exists, show diff (type) to be applied
		SchemaDiff diff = SchemaUtils.diffModel(conn, migrationsSchemaName, migrationsTable);
		if(diff.getDiffListSize()>0) {
			log.info("migration table '"+(migrationsSchemaName!=null?migrationsSchemaName+".":"")+
					migrationsTable+"' needs changes [diff: "+diff+"]");
			log.info("changes: "+diff.getChildren());
			return;
		}
		else {
			log.info("migration table '"+qualifiedTableName(migrationsTable)+"' is up-to-date");
		}
		if(useLock) {
			checkLockTable(null, true);
		}
		
		// show migrations
		MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
		List<Migration> mds = md.listVersionedMigrations(conn);
		MigrationIO.sortMigrationsByVersion(mds);
		if(log.isDebugEnabled()) {
			log.debug(">> db migrations:");
			for(Migration m: mds) {
				log.debug(m);
			}
		}
		
		List<Migration> mios = listFsVersionedMigrations(getChecksumForVersionedScripts);
		MigrationIO.sortMigrationsByVersion(mios);
		if(log.isDebugEnabled()) {
			log.debug(">> filesystem migrations:");
			for(Migration m: mios) {
				log.debug(m);
			}
		}
		
		// if has duplications, show duplicates; migrations cannot run when there are dups
		boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
		if(hasDbDuplicates) {
			Set<DotVersion> dups = MigrationIO.getDuplicatedVersions(mds);
			log.warn("database migrations have duplicates [#"+dups.size()+"]");
			log.info("database duplicates: "+dups);
		}
		boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
		if(hasFsDuplicates) {
			Set<DotVersion> dups = MigrationIO.getDuplicatedVersions(mios);
			log.warn("filesystem migrations have duplicates [#"+dups.size()+"]");
			log.info("filesystem duplicates: "+dups);
			for(DotVersion v: dups) {
				List<Migration> dm = MigrationIO.getMigrationsFromVersion(mios, v);
				log.info("version '"+v+"' - dups[#"+dm.size()+"]: "+dm);
			}
		}
		if(hasDbDuplicates || hasFsDuplicates) {
			log.warn("duplicated migration versions found "+
					"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+"]. can't proceed");
			return;
		}
		
		// migrations status
		Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
		Set<DotVersion> vio = MigrationIO.getVersionSet(mios);

		// show pending migrations
		Set<DotVersion> vio0 = MigrationIO.diffSets(vio, vdb);
		if(vio0.size()>0) {
			log.info(vio0.size()+" pending migrations: "+vio0);
			Set<DotVersion> outOfOrder = findOutOfOrderVersions(mds, mios);
			if(outOfOrder.size()>0) {
				log.warn(outOfOrder.size()+" out-of-order pending migration(s): "+outOfOrder);
			}
		}
		Set<DotVersion> intersect = MigrationIO.intersectSets(vio, vdb);
		if(intersect.size()>0) {
			log.info(intersect.size()+" migrations already executed: "+intersect);
		}
		for(String err: validateVersionedMigrations(mds, mios)) {
			log.warn("validation warning: "+err);
		}

		// check undo (down) scripts
		List<Migration> mUndos = listFsUndoMigrations(false);
		if(!mUndos.isEmpty()) {
			for(String err: checkUndoMigrations(mios, mUndos)) {
				log.warn(err);
			}
			Set<DotVersion> undoableApplied = MigrationIO.intersectSets(vdb, MigrationIO.getVersionSet(mUndos));
			log.info(undoableApplied.size()+" of "+vdb.size()+" applied versioned migration(s) have undo scripts: "+undoableApplied);
		}
		
		// show repeatable migrations
		if(repeatableMigrationsDirs!=null) {
			doStatus4RepeatableMigrations(md);
		}
		
		ConnectionUtil.doRollbackIfNotAutocommit(conn);
	}

	/*
	 * validate: verify migration table schema (and lock table schema when use-lock=true), no duplicate versions/scripts,
	 * no missing/renamed/modified applied migrations, no orphan down-scripts
	 * does not perform any change in database (dry-run has no effect)
	 */
	public void doValidate() throws SQLException, FileNotFoundException, IOException {
		log.info(">> validate action");
		List<String> errors = new ArrayList<>();

		// 1. check migration table schema (and lock table schema when use-lock=true)
		SchemaDiff diff = SchemaUtils.diffModel(conn, migrationsSchemaName, migrationsTable);
		if(diff.getDiffListSize()>0) {
			String msg = "migration table '"+qualifiedTableName(migrationsTable)+"' needs changes [diff: "+diff+"]";
			errors.add(msg);
			handleValidationErrors(errors);
			return;
		}
		if(useLock) {
			checkLockTable(errors, false);
		}

		// 2. load versioned migrations from DB & FS
		MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
		List<Migration> mds = md.listVersionedMigrations(conn);
		MigrationIO.sortMigrationsByVersion(mds);

		List<Migration> mios = listFsVersionedMigrations(getChecksumForVersionedScripts);
		MigrationIO.sortMigrationsByVersion(mios);

		boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
		boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
		if(hasDbDuplicates || hasFsDuplicates) {
			errors.add("duplicated migration versions found "+
					"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+"]");
		}
		else {
			errors.addAll(validateVersionedMigrations(mds, mios));
			if(!allowOutOfOrder) {
				Set<DotVersion> outOfOrder = findOutOfOrderVersions(mds, mios);
				if(outOfOrder.size()>0) {
					errors.add(outOfOrder.size()+" out-of-order pending migration(s) found "+outOfOrder+
							" (set '"+PROP_ALLOW_OUT_OF_ORDER+"=true' to allow)");
				}
			}
		}

		// 3. check undo (down) scripts (duplicates & orphan down-scripts without matching up-script)
		List<Migration> mUndos = listFsUndoMigrations(false);
		errors.addAll(checkUndoMigrations(mios, mUndos));

		// 4. check repeatable migrations (duplicates & missing from FS)
		if(repeatableMigrationsDirs!=null) {
			List<Migration> umd = md.listUnversionedMigrations(conn);
			List<Migration> umfs = listFsRepeatableMigrations(true);
			errors.addAll(checkRepeatableMigrations(umd, umfs));
		}

		ConnectionUtil.doRollbackIfNotAutocommit(conn);
		handleValidationErrors(errors);
	}

	void checkLockTable(List<String> errors, boolean logDetails) throws SQLException {
		SchemaDiff lockDiff = SchemaUtils.diffLockModel(conn, migrationsSchemaName, lockTable);
		if(lockDiff.getDiffListSize()>0) {
			String msg = "lock table '"+qualifiedTableName(lockTable)+"' needs changes [diff: "+lockDiff+"]";
			if(errors!=null) {
				errors.add(msg);
			}
			else {
				log.info(msg);
				log.info("lock table changes: "+lockDiff.getChildren());
			}
		}
		else {
			MigrationLockDao lockDao = new MigrationLockDao(migrationsSchemaName, lockTable);
			MigrationLockDao.LockInfo info = lockDao.getLockInfo(conn);
			if(info!=null) {
				log.warn("lock table '"+qualifiedTableName(lockTable)+"' is currently LOCKED ["+info+"]");
			}
			else if(logDetails) {
				log.info("lock table '"+qualifiedTableName(lockTable)+"' is up-to-date and unlocked");
			}
		}
	}

	static List<String> checkUndoMigrations(List<Migration> mios, List<Migration> mUndos) {
		List<String> issues = new ArrayList<>();
		if(mUndos.isEmpty()) { return issues; }
		if(MigrationIO.hasDuplicatedVersions(mUndos)) {
			Set<DotVersion> uDups = MigrationIO.getDuplicatedVersions(mUndos);
			issues.add("duplicated undo (down) migration versions found "+uDups);
		}
		Set<DotVersion> orphanDowns = findOrphanUndoVersions(mios, mUndos);
		if(!orphanDowns.isEmpty()) {
			issues.add(orphanDowns.size()+" undo (down) script(s) with no corresponding forward (up) migration "+orphanDowns);
		}
		return issues;
	}

	static List<String> checkRepeatableMigrations(List<Migration> umd, List<Migration> umfs) {
		List<String> issues = new ArrayList<>();
		if(MigrationIO.hasDuplicatedScripts(umfs)) {
			issues.add("duplicated repeatable migration scripts found "+MigrationIO.getDuplicatedScripts(umfs));
		}
		Set<String> sdb = MigrationIO.getScriptSet(umd);
		Set<String> sio = MigrationIO.getScriptSet(umfs);
		Set<String> missingRep = MigrationIO.diffSets(sdb, sio);
		if(missingRep.size()>0) {
			issues.add(missingRep.size()+" executed repeatable migrations with no filesystem correspondence "+missingRep);
		}
		return issues;
	}

	/*
	 * repair: reconcile migration history metadata (checksums, renamed scripts, and optionally missing-from-FS entries)
	 * does not execute migration scripts
	 */
	public void doRepair() throws SQLException, FileNotFoundException, IOException {
		log.info(">> repair"+dryRunRemark());
		long initTime = System.currentTimeMillis();
		if(abortIfBaselineProperties("repair")) {
			return;
		}

		// parse repair-versions filter if provided
		Set<DotVersion> allowedVersions = null;
		if(repairVersions!=null) {
			allowedVersions = new TreeSet<>();
			for(String vStr: repairVersions) {
				allowedVersions.add(DotVersion.getDotVersion(vStr));
			}
			log.info("repair-versions = "+allowedVersions);
		}

		// optionally force-release stuck lock row before acquiring lock or repairing metadata
		if(repairReleaseLock) {
			SchemaDiff lockDiff = SchemaUtils.diffLockModel(conn, migrationsSchemaName, lockTable);
			if(lockDiff.getDiffListSize()>0) {
				String message = "lock table '"+qualifiedTableName(lockTable)+"' needs changes [diff: "+lockDiff+"]. can't release lock";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}
			MigrationLockDao lockDao = new MigrationLockDao(migrationsSchemaName, lockTable);
			if(!isDryRun()) {
				int released = lockDao.forceRelease(conn);
				log.info("repair: force-released "+released+" lock row(s) from '"+qualifiedTableName(lockTable)+"'");
			}
			else {
				MigrationLockDao.LockInfo info = lockDao.getLockInfo(conn);
				log.info("repair: would force-release lock on '"+qualifiedTableName(lockTable)+"' [currently: "+(info!=null?info:"unlocked")+"] [dry-run is true]");
			}
		}

		// check migration table schema
		SchemaDiff diff = SchemaUtils.diffModel(conn, migrationsSchemaName, migrationsTable);
		if(diff.getDiffListSize()>0) {
			String message = "migration table '"+(migrationsSchemaName!=null?migrationsSchemaName+".":"")+
					migrationsTable+"' needs changes [diff: "+diff+"]. can't proceed";
			log.error(message);
			if(failonerror) {
				throw new IllegalStateException(message);
			}
			return;
		}

		String lockOwner = null;
		if(useLock && !isDryRun()) {
			lockOwner = acquireLock();
			if(lockOwner==null) {
				return;
			}
		}

		try {
			MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
			List<Migration> mds = md.listVersionedMigrations(conn);
			MigrationIO.sortMigrationsByVersion(mds);

			List<Migration> mios = listFsVersionedMigrations(getChecksumForVersionedScripts);
			MigrationIO.sortMigrationsByVersion(mios);

			boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
			boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
			if(hasDbDuplicates || hasFsDuplicates) {
				String message = "duplicated migration versions found "+
						"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+"]. can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}

			long countChecksumUpdated = 0, countRenamed = 0, countRemovedVersioned = 0, countRemovedRepeatables = 0;

			Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
			Set<DotVersion> vio = MigrationIO.getVersionSet(mios);
			Set<DotVersion> intersect = MigrationIO.intersectSets(vio, vdb);

			// 1. repair renamed scripts & checksums for applied versioned migrations
			for(DotVersion v: intersect) {
				if(allowedVersions!=null && !allowedVersions.contains(v)) {
					continue;
				}
				Migration mdb = MigrationIO.getMigrationsFromVersion(mds, v).get(0);
				Migration mfs = MigrationIO.getMigrationsFromVersion(mios, v).get(0);

				if(repairScriptNames && !mdb.getScript().equals(mfs.getScript())) {
					if(!isDryRun()) {
						log.info("updating script name for version '"+v+"': '"+mdb.getScript()+"' -> '"+mfs.getScript()+"'");
						md.updateScriptByVersion(mfs, conn);
					}
					else {
						log.info("would update script name for version '"+v+"': '"+mdb.getScript()+"' -> '"+mfs.getScript()+"' [dry-run is true]");
					}
					countRenamed++;
				}

				if(repairChecksums && (mdb.getCrc32()==null || !mdb.matchesChecksum(mfs))) {
					if(!isDryRun()) {
						log.info("updating checksum for version '"+v+"' [script="+mfs.getScript()+"]: "+mdb.getChecksumString()+" -> "+mfs.getChecksumString());
						md.updateChecksumByVersion(mfs, mfs.getCrc32(), conn);
					}
					else {
						log.info("would update checksum for version '"+v+"' [script="+mfs.getScript()+"]: "+mdb.getChecksumString()+" -> "+mfs.getChecksumString()+" [dry-run is true]");
					}
					countChecksumUpdated++;
				}
			}

			// 2. optionally remove applied versioned migrations missing from FS
			Set<DotVersion> missingOnFs = MigrationIO.diffSets(vdb, vio);
			if(missingOnFs.size()>0) {
				if(repairRemoveMissing) {
					for(DotVersion v: missingOnFs) {
						if(allowedVersions!=null && !allowedVersions.contains(v)) {
							continue;
						}
						Migration mdb = MigrationIO.getMigrationsFromVersion(mds, v).get(0);
						if(!isDryRun()) {
							log.info("removing missing versioned migration "+mdb);
							md.removeByVersion(mdb, conn);
						}
						else {
							log.info("would remove missing versioned migration "+mdb+" [dry-run is true]");
						}
						countRemovedVersioned++;
					}
				}
				else {
					log.warn(missingOnFs.size()+" executed migrations with no filesystem correspondence "+missingOnFs+
							" (set '"+PROP_REPAIR_REMOVE_MISSING+"=true' to remove)");
				}
			}

			// 3. optionally remove applied repeatable migrations missing from FS (skipped if scoped via repair-versions)
			if(repeatableMigrationsDirs!=null && allowedVersions==null) {
				List<Migration> umd = md.listUnversionedMigrations(conn);
				List<Migration> umfs = listFsRepeatableMigrations(true);
				if(MigrationIO.hasDuplicatedScripts(umfs)) {
					String message = "duplicated repeatable migration scripts found "+MigrationIO.getDuplicatedScripts(umfs)+". can't proceed";
					log.error(message);
					if(failonerror) {
						throw new IllegalStateException(message);
					}
					return;
				}
				Set<String> sdb = MigrationIO.getScriptSet(umd);
				Set<String> sio = MigrationIO.getScriptSet(umfs);
				Set<String> missingRep = MigrationIO.diffSets(sdb, sio);
				if(missingRep.size()>0) {
					if(repairRemoveMissing) {
						for(String script: missingRep) {
							Migration mdb = MigrationIO.getMigrationsFromScript(umd, script).get(0);
							if(!isDryRun()) {
								log.info("removing missing repeatable migration "+mdb);
								md.removeByScript(mdb, conn);
							}
							else {
								log.info("would remove missing repeatable migration "+mdb+" [dry-run is true]");
							}
							countRemovedRepeatables++;
						}
					}
					else {
						log.warn(missingRep.size()+" executed repeatable migrations with no filesystem correspondence "+missingRep+
								" (set '"+PROP_REPAIR_REMOVE_MISSING+"=true' to remove)");
					}
				}
			}

			long totalChanges = countChecksumUpdated + countRenamed + countRemovedVersioned + countRemovedRepeatables;
			if(!isDryRun() && totalChanges > 0) {
				ConnectionUtil.doCommitIfNotAutocommit(conn);
			}
			else {
				ConnectionUtil.doRollbackIfNotAutocommit(conn);
			}
			log.info("repair: #checksum-updated = "+countChecksumUpdated +
					" ; #renamed = "+countRenamed +
					" ; #removed-versioned = "+countRemovedVersioned +
					" ; #removed-repeatables = "+countRemovedRepeatables +
					" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
		}
		finally {
			if(lockOwner!=null) {
				releaseLock(lockOwner);
			}
		}
	}

	void handleValidationErrors(List<String> errors) {
		if(errors.isEmpty()) {
			log.info("validation passed");
			return;
		}
		for(String err: errors) {
			log.error("validation error: "+err);
		}
		String summary = "validation failed with "+errors.size()+" error(s): "+errors;
		if(failonerror) {
			throw new IllegalStateException(summary);
		}
	}

	static List<String> validateVersionedMigrations(List<Migration> mds, List<Migration> mios) {
		List<String> errors = new ArrayList<>();
		Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
		Set<DotVersion> vio = MigrationIO.getVersionSet(mios);

		Set<DotVersion> missingOnFs = MigrationIO.diffSets(vdb, vio);
		if(missingOnFs.size()>0) {
			errors.add(missingOnFs.size()+" executed migrations with no filesystem correspondence "+missingOnFs);
		}

		Set<DotVersion> intersect = MigrationIO.intersectSets(vio, vdb);
		errors.addAll(checkAppliedVersionedMigrations(mds, mios, intersect));
		return errors;
	}

	static List<String> checkAppliedVersionedMigrations(List<Migration> mds, List<Migration> mios, Set<DotVersion> intersect) {
		List<String> errors = new ArrayList<>();
		for(DotVersion v: intersect) {
			Migration mdb = MigrationIO.getMigrationsFromVersion(mds, v).get(0);
			Migration mfs = MigrationIO.getMigrationsFromVersion(mios, v).get(0);
			if(!mdb.getScript().equals(mfs.getScript())) {
				errors.add("script name mismatch for version '"+v+"': db='"+mdb.getScript()+"' ; fs='"+mfs.getScript()+"'");
			}
			if(mdb.getCrc32()==null) {
				log.warn("migration version '"+v+"' [script="+mdb.getScript()+"] has null checksum in DB (skipping checksum comparison)");
			}
			else if(!mdb.matchesChecksum(mfs)) {
				errors.add("checksum mismatch for version '"+v+"' [script="+mfs.getScript()+"]: db="+mdb.getChecksumString()+" ; fs="+mfs.getChecksumString());
			}
		}
		return errors;
	}

	static Set<DotVersion> findOutOfOrderVersions(List<Migration> mds, List<Migration> mios) {
		Set<DotVersion> outOfOrder = new TreeSet<>();
		if(mds.isEmpty()) { return outOfOrder; }
		DotVersion maxDbVersion = null;
		for(Migration m: mds) {
			DotVersion v = m.getVersion();
			if(maxDbVersion==null || v.compareTo(maxDbVersion) > 0) {
				maxDbVersion = v;
			}
		}
		Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
		Set<DotVersion> vio = MigrationIO.getVersionSet(mios);
		Set<DotVersion> pending = MigrationIO.diffSets(vio, vdb);
		for(DotVersion v: pending) {
			if(v.compareTo(maxDbVersion) < 0) {
				outOfOrder.add(v);
			}
		}
		return outOfOrder;
	}

	static Set<DotVersion> findOrphanUndoVersions(List<Migration> upMigs, List<Migration> downMigs) {
		Set<DotVersion> vUp = MigrationIO.getVersionSet(upMigs);
		Set<DotVersion> vDown = MigrationIO.getVersionSet(downMigs);
		return MigrationIO.diffSets(vDown, vUp);
	}

	/*
	 * undo: revert applied versioned migrations in descending order using matching '.down.<ext>' scripts
	 * safe default: reverts only the 1 latest applied versioned migration unless target-version or max-migrations is set
	 * dry-run: only shows which migrations would be undone
	 */
	public void doUndo() throws SQLException, FileNotFoundException, IOException {
		log.info(">> undo"+dryRunRemark());
		long initTime = System.currentTimeMillis();
		if(abortIfBaselineProperties("undo")) {
			return;
		}
		if(conn.getAutoCommit()) {
			log.warn("autocommit is enabled. not recommended for undo action");
		}
		DotVersion lowerTarget = null;
		if(targetVersion!=null) {
			lowerTarget = DotVersion.getDotVersion(targetVersion);
			log.info("target-version = "+lowerTarget);
		}
		Integer effectiveMax = maxMigrations;
		if(effectiveMax!=null) {
			log.info("max-migrations = "+effectiveMax);
		}
		else if(lowerTarget==null) {
			effectiveMax = 1;
			log.info("max-migrations = 1 (default for undo)");
		}

		// check migration table schema
		SchemaDiff diff = SchemaUtils.diffModel(conn, migrationsSchemaName, migrationsTable);
		if(diff.getDiffListSize()>0) {
			String message = "migration table '"+qualifiedTableName(migrationsTable)+"' needs changes [diff: "+diff+"]. can't proceed";
			log.error(message);
			if(failonerror) {
				throw new IllegalStateException(message);
			}
			return;
		}

		String lockOwner = null;
		if(useLock && !isDryRun()) {
			lockOwner = acquireLock();
			if(lockOwner==null) {
				return;
			}
		}

		try {
			MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
			List<Migration> mds = md.listVersionedMigrations(conn);
			MigrationIO.sortMigrationsByVersion(mds);

			List<Migration> mios = listFsVersionedMigrations(false);
			List<Migration> mUndos = listFsUndoMigrations(false);

			boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
			boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
			boolean hasUndoDuplicates = MigrationIO.hasDuplicatedVersions(mUndos);
			if(hasDbDuplicates || hasFsDuplicates || hasUndoDuplicates) {
				String message = "duplicated migration versions found "+
						"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+
						";hasUndoDuplicates="+hasUndoDuplicates+"]. can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}

			Set<DotVersion> orphanDowns = findOrphanUndoVersions(mios, mUndos);
			if(!orphanDowns.isEmpty()) {
				String message = orphanDowns.size()+" undo (down) script(s) have no corresponding forward (up) migration "+
						orphanDowns+". can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}

			// select migrations to undo in descending version order
			List<Migration> mdsDesc = new ArrayList<>(mds);
			Collections.reverse(mdsDesc);
			List<Migration> toUndo = new ArrayList<>();
			for(Migration mdb: mdsDesc) {
				if(lowerTarget!=null && mdb.getVersion().compareTo(lowerTarget) <= 0) {
					break;
				}
				if(effectiveMax!=null && toUndo.size() >= effectiveMax) {
					break;
				}
				toUndo.add(mdb);
			}

			if(toUndo.isEmpty()) {
				log.info("undo: no migrations to undo");
				ConnectionUtil.doRollbackIfNotAutocommit(conn);
				return;
			}

			// pre-flight check: verify every selected version has a matching undo script
			List<DotVersion> missingUndos = new ArrayList<>();
			for(Migration mdb: toUndo) {
				if(MigrationIO.getMigrationsFromVersion(mUndos, mdb.getVersion()).isEmpty()) {
					missingUndos.add(mdb.getVersion());
				}
			}
			if(!missingUndos.isEmpty()) {
				String message = missingUndos.size()+" migration(s) to undo have no corresponding undo (down) script "+
						missingUndos+". can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}

			long countUndone = 0;
			try {
				for(Migration mdb: toUndo) {
					Migration undoMig = MigrationIO.getMigrationsFromVersion(mUndos, mdb.getVersion()).get(0);
					if(Migration.STATUS_BASELINED.equals(mdb.getRunStatus())) {
						log.warn("undoing baselined migration "+mdb);
					}
					if(!isDryRun()) {
						log.info("undoing migration "+mdb+" using script '"+undoMig.getScript()+"'");
						try {
							executeScript(undoMig);
							md.removeByVersion(mdb, conn);
							ConnectionUtil.doCommitIfNotAutocommit(conn);
							countUndone++;
						}
						catch(SQLException e) {
							log.warn("error executing undo script '"+undoMig.getScript()+"': "+e);
							ConnectionUtil.doRollbackIfNotAutocommit(conn);
							if(failonerror) {
								throw e;
							}
						}
					}
					else {
						log.info("would undo migration "+mdb+" using script '"+undoMig.getScript()+"' [dry-run is true]");
						countUndone++;
					}
				}
			}
			finally {
				log.info("undo: migrations... #undone = "+countUndone +
						" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
			}

			ConnectionUtil.doRollbackIfNotAutocommit(conn);
		}
		finally {
			if(lockOwner!=null) {
				releaseLock(lockOwner);
			}
		}
	}
	
	void doStatus4RepeatableMigrations(MigrationDao md) throws SQLException, FileNotFoundException, IOException {
		List<Migration> umd = md.listUnversionedMigrations(conn);
		umd.sort(new Migration.MigrationScriptComparator());
		if(log.isDebugEnabled()) {
			log.debug(">> db repeatable migrations:");
			for(Migration m: umd) {
				log.debug(m);
			}
		}
		List<Migration> umfs = listFsRepeatableMigrations(true);
		umfs.sort(new Migration.MigrationScriptComparator());
		if(log.isDebugEnabled()) {
			log.debug(">> filesystem repeatable migrations:");
			for(Migration m: umfs) {
				log.debug(m);
			}
		}
		//XXX: check for duplicates... hasDuplicates?
		for(String err: checkRepeatableMigrations(umd, umfs)) {
			log.warn(err);
		}
		if(MigrationIO.hasDuplicatedScripts(umfs)) {
			return;
		}
		Set<String> sdb = MigrationIO.getScriptSet(umd);
		Set<String> sio = MigrationIO.getScriptSet(umfs);
		
		// show pending migrations
		Set<String> pendingMigs = MigrationIO.diffSets(sio, sdb);
		if(pendingMigs.size()>0) {
			log.info(pendingMigs.size()+" pending repeatable migrations: "+pendingMigs);
		}
		
		// show pending (updated) migrations
		Set<String> intersect = MigrationIO.intersectSets(sdb, sio);
		findUnmatchedChecksumScripts(umd, umfs, intersect, false);
	}

	static Set<String> findUnmatchedChecksumScripts(List<Migration> umd, List<Migration> umfs, Set<String> intersect, boolean failOnError) {
		Set<String> unmatchedChecksumMigs = new TreeSet<>();
		for(String s: intersect) {
			List<Migration> mdbl = MigrationIO.getMigrationsFromScript(umd, s);
			List<Migration> mfsl = MigrationIO.getMigrationsFromScript(umfs, s);
			if(mdbl.size()!=1) {
				String message = "multiple or none migration in DB with script '"+s+"' [#"+mdbl.size()+"]";
				log.warn(message);
				if(failOnError) {
					throw new IllegalStateException(message);
				}
				continue;
			}
			if(mfsl.size()!=1) {
				String message = "multiple or none migration in filesystem with script '"+s+"' [#"+mfsl.size()+"]";
				log.warn(message);
				if(failOnError) {
					throw new IllegalStateException(message);
				}
				continue;
			}
			Migration mdb0 = mdbl.get(0);
			Migration mfs0 = mfsl.get(0);
			//log.debug("checking for changed checksum: "+s+" "+mdb0.getCrc32()+" / "+mfs0.getCrc32());
			if(!mdb0.matchesChecksum(mfs0)) {
				unmatchedChecksumMigs.add(s);
				log.debug("script '"+s+"' has unmatching checksum: db="+mdb0.getChecksumString()+" ; fs="+mfs0.getChecksumString());
			}
		}
		if(unmatchedChecksumMigs.size()>0) {
			log.info(unmatchedChecksumMigs.size()+" pending (updated) repeatable migrations: "+unmatchedChecksumMigs);
		}
		return unmatchedChecksumMigs;
	}
	
	/*
	 * migrate: execute pending migrations + update migration table
	 * dry-run: only shows with migrations would be executed
	 * options: run-versioned-migrations ; run-repeatable-migrations
	 */
	public void doMigrate() throws SQLException, FileNotFoundException, IOException {
		log.info(">> migrate"+dryRunRemark());
		long initTime = System.currentTimeMillis();
		if(abortIfBaselineProperties("migrate")) {
			return;
		}
		boolean isAutoCommit = conn.getAutoCommit();
		if(isAutoCommit) { // && !isDryRun() 
			log.warn("autocommit is enabled. not recommended for migrate action");
		}
		DotVersion upperVersion = null;
		if(targetVersion!=null) {
			upperVersion = DotVersion.getDotVersion(targetVersion);
			log.info("target-version = "+upperVersion);
		}
		if(maxMigrations!=null) {
			log.info("max-migrations = "+maxMigrations);
		}

		String lockOwner = null;
		if(useLock && !isDryRun()) {
			lockOwner = acquireLock();
			if(lockOwner==null) {
				return;
			}
		}

		try {
			MigrationDao md = new MigrationDao(migrationsSchemaName, migrationsTable);
			List<Migration> mds = md.listVersionedMigrations(conn);
			MigrationIO.sortMigrationsByVersion(mds);

			List<Migration> mios = listFsVersionedMigrations(getChecksumForVersionedScripts);
			MigrationIO.sortMigrationsByVersion(mios);

			boolean hasDbDuplicates = MigrationIO.hasDuplicatedVersions(mds);
			boolean hasFsDuplicates = MigrationIO.hasDuplicatedVersions(mios);
			if(hasDbDuplicates || hasFsDuplicates) {
				String message = "duplicated migration versions found "+
						"[hasDbDuplicates="+hasDbDuplicates+";hasFsDuplicates="+hasFsDuplicates+"]. can't proceed";
				log.error(message);
				if(failonerror) {
					throw new IllegalStateException(message);
				}
				return;
			}

			if(validateOnMigrate) {
				List<String> validationErrors = validateVersionedMigrations(mds, mios);
				if(!validationErrors.isEmpty()) {
					handleValidationErrors(validationErrors);
					return;
				}
			}

			if(!allowOutOfOrder) {
				Set<DotVersion> outOfOrder = findOutOfOrderVersions(mds, mios);
				if(outOfOrder.size()>0) {
					String message = outOfOrder.size()+" out-of-order pending migration(s) found "+outOfOrder+
							" (set '"+PROP_ALLOW_OUT_OF_ORDER+"=true' to allow). can't proceed";
					log.error(message);
					if(failonerror) {
						throw new IllegalStateException(message);
					}
					return;
				}
			}
			
			Set<DotVersion> vdb = MigrationIO.getVersionSet(mds);
			Set<DotVersion> vio = MigrationIO.getVersionSet(mios);
			Set<DotVersion> pendingMigVers = MigrationIO.diffSets(vio, vdb);
			if(pendingMigVers.size()>0) {
				log.info(pendingMigVers.size()+" pending migrations: "+pendingMigVers);
			}

			/*
			Set<DotVersion> intersect = MigrationIO.intersectSets(vio, vdb);
			if(intersect.size()>0) {
				log.info(intersect.size()+" migrations already executed: "+intersect);
			}
			*/
			/*
			for(DotVersion v: pendingMigVers) {
				Migration m = MigrationIO.getMigrationsFromVersion(mios, v).get(0);
				if(!isDryRun()) {
					//XXX...
				}
			}
			*/

			long countExecuted = 0, countNotRun = 0, countSkipped = 0;
			String auditUser = resolveInstalledBy();
			try {
				//List<Migration> pendingMigs = new ArrayList<>();
				for(Migration m: mios) {
					DotVersion fsmv = m.getVersion();
					if(vdb.contains(fsmv)) {
						// db already has this migration, do nothing
						log.debug("migration "+m+" already executed. doing nothing");
						countNotRun += 1;
					}
					else if(upperVersion!=null && upperVersion.compareTo(fsmv) < 0) {
						log.info("migration "+m+" skipped: version '"+fsmv+"' greater than target-version '"+upperVersion+"'");
						countSkipped += 1;
					}
					else if(maxMigrations!=null && countExecuted >= maxMigrations) {
						log.info("migration "+m+" skipped: max-migrations limit reached ["+maxMigrations+"]");
						countSkipped += 1;
					}
					else {
						//pendingMigs.add(m);
						if(!isDryRun()) {
							// insert/save migration
							log.info("migration "+m+" will be executed");
							// exec and save and commit
							try {
								long scriptStart = System.currentTimeMillis();
								executeScript(m);
								long scriptElapsed = System.currentTimeMillis() - scriptStart;
								m.setAuditInfo(new Timestamp(System.currentTimeMillis()), auditUser, scriptElapsed, Migration.STATUS_EXECUTED);
								md.save(m, conn);
								ConnectionUtil.doCommitIfNotAutocommit(conn);
							}
							catch(SQLException e) {
								log.warn("error executing migration: "+e);
								ConnectionUtil.doRollbackIfNotAutocommit(conn);
								if(failonerror) {
									throw e;
								}
							}
						}
						else {
							log.info("migration "+m+" would be executed [dry-run is true]");
						}
						countExecuted += 1;
					}
				}
				/*
				for(Migration m: pendingMigs) {
					if(!isDryRun()) {
						// insert/save migration
						log.info("migration "+m+" will be executed");
						// exec and save and commit
						try {
							executeScript(versionedMigrationsDir, m.getScript());
							md.save(m, conn);
							ConnectionUtil.doCommitIfNotAutocommit(conn);
						}
						catch(SQLException e) {
							log.warn("error executing migration: "+e);
							ConnectionUtil.doRollbackIfNotAutocommit(conn);
							if(failonerror) {
								throw e;
							}
						}
					}
					else {
						log.info("migration "+m+" would be executed [dry-run is true]");
					}
					countExecuted += 1;
				}
				*/
			}
			finally {
				log.info("migrate: migrations... #executed = "+countExecuted +
						" ; #not-run (already executed) = "+countNotRun +
						(countSkipped > 0 ? " ; #skipped = "+countSkipped : "") +
						" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
			}
			
			// run repeatable migrations
			if(repeatableMigrationsDirs!=null) {
				doMigrateRepeatableMigrations(md);
			}

			ConnectionUtil.doRollbackIfNotAutocommit(conn);
		}
		finally {
			if(lockOwner!=null) {
				releaseLock(lockOwner);
			}
		}
	}

	void doMigrateRepeatableMigrations(MigrationDao md) throws SQLException, FileNotFoundException, IOException {
		log.info(">> migrate::repeatables"+dryRunRemark());
		long initTime = System.currentTimeMillis();
		List<Migration> umd = md.listUnversionedMigrations(conn);
		MigrationIO.sortMigrationsByScript(umd);
		List<Migration> umfs = listFsRepeatableMigrations(true);
		MigrationIO.sortMigrationsByScript(umfs);
		//XXX: check for duplicates... hasDuplicates?
		if(MigrationIO.hasDuplicatedScripts(umfs)) {
			String message = "duplicated repeatable migration scripts found "+MigrationIO.getDuplicatedScripts(umfs)+". can't proceed";
			log.error(message);
			if(failonerror) {
				throw new IllegalStateException(message);
			}
			return;
		}
		Set<String> sdb = MigrationIO.getScriptSet(umd);
		Set<String> sio = MigrationIO.getScriptSet(umfs);

		// show executed repeatable migrations with no filesystem correspondence
		Set<String> vdb0 = MigrationIO.diffSets(sdb, sio);
		if(vdb0.size()>0) {
			String message = vdb0.size()+" executed repeatable migrations with no filesystem correspondence";
			log.warn(message);
			if(failonerror) {
				throw new IllegalStateException(message);
			}
		}
		
		// show pending migrations
		Set<String> pendingMigs = MigrationIO.diffSets(sio, sdb);
		if(pendingMigs.size()>0) {
			log.info(pendingMigs.size()+" pending repeatable migrations: "+pendingMigs);
		}
		
		// show pending (updated) migrations
		//log.debug("db repeatables: "+sdb);
		//log.debug("fs repeatables: "+sio);
		Set<String> intersect = MigrationIO.intersectSets(sdb, sio);
		log.debug("known repeatables [#"+intersect.size()+"]: "+intersect);
		Set<String> unmatchedChecksumMigs = findUnmatchedChecksumScripts(umd, umfs, intersect, failonerror);
		long countAlreadyExecuted = intersect.size() - unmatchedChecksumMigs.size();
		
		// execute all pending migrations
		Set<String> allPendingMigs = new TreeSet<>();
		allPendingMigs.addAll(pendingMigs);
		allPendingMigs.addAll(unmatchedChecksumMigs);
		long countExecutedNew = 0, countExecutedUpdated = 0;
		String auditUser = resolveInstalledBy();
		try {
			for(String s: allPendingMigs) {
				List<Migration> mdbl = MigrationIO.getMigrationsFromScript(umd, s);
				List<Migration> mfsl = MigrationIO.getMigrationsFromScript(umfs, s);
				Migration mdb = null;
				if(mdbl.size()>0) {
					mdb = mdbl.get(0);
				}
				Migration mfs = mfsl.get(0);
				
				// execute migration
				if(!isDryRun()) {
					// insert/save migration
					log.info( (mdb==null?"new ":"updated ") + "repeatable migration "+mfs+" will be executed");
					// exec and save and commit
					try {
						long scriptStart = System.currentTimeMillis();
						executeScript(mfs);
						long scriptElapsed = System.currentTimeMillis() - scriptStart;
						mfs.setAuditInfo(new Timestamp(System.currentTimeMillis()), auditUser, scriptElapsed, Migration.STATUS_EXECUTED);
						if(mdb==null) {
							md.save(mfs, conn);
							countExecutedNew++;
						}
						else {
							md.updateRepeatableExecution(mfs, conn);
							countExecutedUpdated++;
						}
						ConnectionUtil.doCommitIfNotAutocommit(conn);
					}
					catch(SQLException e) {
						log.warn("error executing migration: "+e);
						ConnectionUtil.doRollbackIfNotAutocommit(conn);
						if(failonerror) {
							throw e;
						}
					}
				}
				else {
					log.info( (mdb==null?"new ":"updated ") + "migration "+mfs+" would be executed [dry-run is true]");
					if(mdb==null) {
						countExecutedNew++;
					}
					else {
						countExecutedUpdated++;
					}
				}
			}
		}
		finally {
			log.info("migrate: repeatable migrations... #executed (new) = "+countExecutedNew +
					" ; #executed (updated) = "+countExecutedUpdated +
					" ; #not-run (already executed) = "+countAlreadyExecuted +
					" [elapsed = "+(System.currentTimeMillis()-initTime)+"ms]");
		}
	}

	boolean hasBaselineProperties() {
		return baseline || baselineVersion!=null || baselineRepeatables!=null;
	}

	boolean abortIfBaselineProperties(String actionName) {
		if(hasBaselineProperties()) {
			String message = "baseline properties should not be used in "+actionName+" action "+
					"[baseline="+baseline+";baselineVersion="+baselineVersion+";baselineRepeatables="+baselineRepeatables+"]. can't proceed";
			log.error(message);
			if(failonerror) {
				throw new IllegalArgumentException(message);
			}
			return true;
		}
		return false;
	}

	public void doSetupAndMigrate() throws SQLException, FileNotFoundException, IOException {
		if(abortIfBaselineProperties("setup-and-migrate")) {
			return;
		}
		doSetup();
		doMigrate();
	}

	void executeScript(Migration m) throws IOException, SQLException {
		ScriptSource source = m.getScriptSource();
		if(source==null) {
			throw new IllegalStateException("No ScriptSource associated with migration: "+m);
		}
		executeScript(source);
	}

	void executeScript(ScriptSource source) throws IOException, SQLException {
		String script = source.getName();
		if(script.endsWith(".sql")) {
			executeFileContents(source);
		}
		else if(script.endsWith(".properties")) { // import.properties
			File file = source.getFile();
			if(file==null) {
				throw new UnsupportedOperationException("'.properties' import scripts are not supported inside JAR classpath locations: "+source.getLocation());
			}
			Importer importer = ImporterUtils.getImporter(file, failonerror);
			importer.setConnection(conn);
			importer.importData();
		}
		// XXX: diff.xml, diff.json
		else {
			String message = "Unknown file type: "+script;
			log.warn(message);
			throw new IllegalArgumentException(message);
		}
	}

	void executeScript(String dir, String script) throws IOException, SQLException {
		executeScript(ScriptSource.of(new File(dir, script)));
	}

	static List<String> findUnresolvedPlaceholders(String sql) {
		List<String> unresolved = new ArrayList<>();
		if(sql==null || sql.indexOf("${") < 0) {
			return unresolved;
		}
		Matcher m = PLACEHOLDER_PATTERN.matcher(sql);
		while(m.find()) {
			unresolved.add(m.group(1));
		}
		return unresolved;
	}

	String replacePlaceholders(String sql, String script) {
		String replaced = ParametrizedProperties.replaceProps(sql, papp);
		List<String> unresolved = findUnresolvedPlaceholders(replaced);
		if(!unresolved.isEmpty()) {
			String message = "unresolved placeholder(s) in script '"+script+"': "+unresolved;
			if(failOnUnresolvedPlaceholders) {
				log.error(message);
				throw new IllegalStateException(message);
			}
			else {
				log.warn(message);
			}
		}
		return replaced;
	}

	/*
	 * see also: tbrugz.sqldump.sqlrun.StmtProc.execFile()
	 */
	void executeFileContents(ScriptSource source) throws IOException, SQLException {
		String script = source.getName();
		int stmtCount = 0;
		long updateCount = 0;
		try (InputStream is = source.openStream();
				Statement st = conn.createStatement()) {
			Tokenizer scanner = TokenizerStrategy.getDefaultTokenizer(is, charset);
			for(String sql: scanner) {
				if(!TokenizerUtil.containsSqlStatmement(sql)) { continue; }
				/*if(replacePropsOnFileContents) {
					//replacing ${...} parameters
					sql = ParametrizedProperties.replaceProps(sql, papp);
				}*/
				if(replacePlaceholders) {
					try {
						sql = replacePlaceholders(sql, script);
					}
					catch(IllegalStateException e) {
						ConnectionUtil.doRollbackIfNotAutocommit(conn);
						throw e;
					}
				}
				try {
					updateCount += st.executeUpdate(sql);
				}
				catch(SQLException e) {
					log.warn("error executing script: "+e+"\nsql = "+sql);
					throw e;
				}
				stmtCount++;
			}
		}
		log.info("script '"+script+"' executed [#statements="+stmtCount+"; #updates="+updateCount+"]");
	}

}
