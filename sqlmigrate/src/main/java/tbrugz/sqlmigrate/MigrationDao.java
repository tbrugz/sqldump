package tbrugz.sqlmigrate;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import tbrugz.sqldump.util.Utils;
import tbrugz.sqlmigrate.util.DmlUtils;

public class MigrationDao {

	static final Log log = LogFactory.getLog(MigrationDao.class);

	static final String[] MIG_COLUMNS = {
		"version", "script", "crc32", "installed_on", "installed_by", "execution_time", "run_status"
	};
	static final String MIG_COLUMNS_STR = Utils.join(Arrays.asList(MIG_COLUMNS), ", ");
	static final String[] MIG_REPEATABLE_UPDATE_COLS = {
		"crc32", "installed_on", "installed_by", "execution_time", "run_status"
	};

	String schemaName;
	String tableName;
	
	public MigrationDao(String schemaName, String tableName) {
		this.schemaName = schemaName;
		this.tableName = tableName;
	}

	public List<Migration> listVersionedMigrations(Connection conn) throws SQLException {
		return listMigrations(conn, true);
	}

	public List<Migration> listUnversionedMigrations(Connection conn) throws SQLException {
		return listMigrations(conn, false);
	}
	
	List<Migration> listMigrations(Connection conn, boolean versioned) throws SQLException {
		List<Migration> ret = new ArrayList<>();
		String sql = "select " + MIG_COLUMNS_STR + " " +
				"from "+ (schemaName!=null?schemaName+".":"") + tableName + " " +
				"where version " + (versioned?"is not null ":"is null ") +
				"order by " + (versioned?"version":"script");
		log.debug("list.sql: "+sql);
		try (Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery(sql)) {
			while(rs.next()) {
				long crcVal = rs.getLong(3);
				Long crc32 = rs.wasNull() ? null : crcVal;
				Timestamp installedOn = rs.getTimestamp(4);
				String installedBy = rs.getString(5);
				long execTimeVal = rs.getLong(6);
				Long executionTime = rs.wasNull() ? null : execTimeVal;
				String runStatus = rs.getString(7);
				Migration m = new Migration(rs.getString(1), rs.getString(2), crc32,
						installedOn, installedBy, executionTime, runStatus);
				ret.add(m);
			}
		}
		return ret;
	}

	static void setNullableLong(PreparedStatement st, int idx, Long val) throws SQLException {
		if(val!=null) {
			st.setLong(idx, val);
		}
		else {
			st.setNull(idx, Types.NUMERIC);
		}
	}

	static void setNullableString(PreparedStatement st, int idx, String val) throws SQLException {
		if(val!=null) {
			st.setString(idx, val);
		}
		else {
			st.setNull(idx, Types.VARCHAR);
		}
	}

	static void setNullableTimestamp(PreparedStatement st, int idx, Timestamp val) throws SQLException {
		if(val!=null) {
			st.setTimestamp(idx, val);
		}
		else {
			st.setNull(idx, Types.TIMESTAMP);
		}
	}

	public int save(Migration mig, Connection conn) throws SQLException {
		String sql = DmlUtils.createInsert(schemaName, tableName, Arrays.asList(MIG_COLUMNS));
		log.debug("save.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			setNullableString(st, 1, mig.getVersion()!=null ? mig.getVersion().asVersionString() : null);
			st.setString(2, mig.getScript());
			setNullableLong(st, 3, mig.getCrc32());
			setNullableTimestamp(st, 4, mig.getInstalledOn());
			setNullableString(st, 5, mig.getInstalledBy());
			setNullableLong(st, 6, mig.getExecutionTime());
			setNullableString(st, 7, mig.getRunStatus());
			st.execute();
			return st.getUpdateCount();
		}
	}

	public int updateChecksumByScript(Migration mig, Long crc32, Connection conn) throws SQLException {
		String sql = DmlUtils.createUpdate(schemaName, tableName, Arrays.asList(new String[]{"crc32"}), Arrays.asList(new String[]{"script"}));
		log.debug("updateChecksumByScript.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			setNullableLong(st, 1, crc32);
			st.setString(2, mig.getScript());
			st.execute();
			return st.getUpdateCount();
		}
	}

	public int updateRepeatableExecution(Migration mig, Connection conn) throws SQLException {
		String sql = DmlUtils.createUpdate(schemaName, tableName, Arrays.asList(MIG_REPEATABLE_UPDATE_COLS), Arrays.asList(MIG_SCRIPT));
		log.debug("updateRepeatableExecution.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			setNullableLong(st, 1, mig.getCrc32());
			setNullableTimestamp(st, 2, mig.getInstalledOn());
			setNullableString(st, 3, mig.getInstalledBy());
			setNullableLong(st, 4, mig.getExecutionTime());
			setNullableString(st, 5, mig.getRunStatus());
			st.setString(6, mig.getScript());
			st.execute();
			return st.getUpdateCount();
		}
	}
	
	static final String[] MIG_VERSION = { "version" };
	static final String[] MIG_SCRIPT = { "script" };
	static final String[] MIG_CRC32 = { "crc32" };

	public int updateChecksumByVersion(Migration mig, Long crc32, Connection conn) throws SQLException {
		String sql = DmlUtils.createUpdate(schemaName, tableName, Arrays.asList(MIG_CRC32), Arrays.asList(MIG_VERSION));
		log.debug("updateChecksumByVersion.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			if(crc32!=null) {
				st.setLong(1, crc32);
			}
			else {
				st.setObject(1, null);
			}
			st.setString(2, mig.getVersion().asVersionString());
			st.execute();
			return st.getUpdateCount();
		}
	}

	public int updateScriptByVersion(Migration mig, Connection conn) throws SQLException {
		String sql = DmlUtils.createUpdate(schemaName, tableName, Arrays.asList(MIG_SCRIPT), Arrays.asList(MIG_VERSION));
		log.debug("updateScriptByVersion.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setString(1, mig.getScript());
			st.setString(2, mig.getVersion().asVersionString());
			st.execute();
			return st.getUpdateCount();
		}
	}
	
	public int removeByVersion(Migration mig, Connection conn) throws SQLException {
		String sql = DmlUtils.createDelete(schemaName, tableName, Arrays.asList(MIG_VERSION));
		log.debug("removeByVersion.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setString(1, mig.getVersion().asVersionString());
			st.execute();
			return st.getUpdateCount();
		}
	}

	public int removeByScript(Migration mig, Connection conn) throws SQLException {
		String sql = DmlUtils.createDelete(schemaName, tableName, Arrays.asList(MIG_SCRIPT));
		log.debug("removeByScript.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setString(1, mig.getScript());
			st.execute();
			return st.getUpdateCount();
		}
	}
	
	public int removeAllUnversioned(Connection conn) throws SQLException {
		String sql = DmlUtils.createDelete(schemaName, tableName, "version is null");
		log.debug("removeAllUnversioned.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.execute();
			return st.getUpdateCount();
		}
	}
	
}
