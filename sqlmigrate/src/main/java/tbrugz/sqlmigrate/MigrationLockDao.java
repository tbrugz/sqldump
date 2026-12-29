package tbrugz.sqlmigrate;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Arrays;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import tbrugz.sqldump.util.ConnectionUtil;
import tbrugz.sqlmigrate.util.DmlUtils;

public class MigrationLockDao {

	static final Log log = LogFactory.getLog(MigrationLockDao.class);

	static final int LOCK_ID = 1;
	static final String[] LOCK_COLUMNS = { "id", "locked_at", "locked_by" };
	static final String[] LOCK_ID_COL = { "id" };
	static final String[] LOCK_ID_OWNER_COLS = { "id", "locked_by" };

	public static class LockInfo {
		final Timestamp lockedAt;
		final String lockedBy;

		public LockInfo(Timestamp lockedAt, String lockedBy) {
			this.lockedAt = lockedAt;
			this.lockedBy = lockedBy;
		}

		public Timestamp getLockedAt() {
			return lockedAt;
		}

		public String getLockedBy() {
			return lockedBy;
		}

		@Override
		public String toString() {
			return "LockInfo[lockedBy="+lockedBy+";lockedAt="+lockedAt+"]";
		}
	}

	final String schemaName;
	final String tableName;

	public MigrationLockDao(String schemaName, String tableName) {
		this.schemaName = schemaName;
		this.tableName = tableName;
	}

	public boolean acquire(Connection conn, String owner) throws SQLException {
		String sql = DmlUtils.createInsert(schemaName, tableName, Arrays.asList(LOCK_COLUMNS));
		log.debug("acquire.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setInt(1, LOCK_ID);
			st.setTimestamp(2, new Timestamp(System.currentTimeMillis()));
			st.setString(3, owner);
			st.executeUpdate();
			ConnectionUtil.doCommitIfNotAutocommit(conn);
			return true;
		}
		catch(SQLException e) {
			ConnectionUtil.doRollbackIfNotAutocommit(conn);
			// distinguish PK/unique lock contention from other SQL errors (e.g. missing lock table)
			if(getLockInfo(conn)!=null) {
				log.debug("lock already held: "+e.getMessage());
				return false;
			}
			throw e;
		}
	}

	public boolean release(Connection conn, String owner) throws SQLException {
		ConnectionUtil.doRollbackIfNotAutocommit(conn);
		String sql = DmlUtils.createDelete(schemaName, tableName, Arrays.asList(LOCK_ID_OWNER_COLS));
		log.debug("release.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setInt(1, LOCK_ID);
			st.setString(2, owner);
			int updated = st.executeUpdate();
			ConnectionUtil.doCommitIfNotAutocommit(conn);
			return updated > 0;
		}
	}

	public int forceRelease(Connection conn) throws SQLException {
		ConnectionUtil.doRollbackIfNotAutocommit(conn);
		String sql = DmlUtils.createDelete(schemaName, tableName, Arrays.asList(LOCK_ID_COL));
		log.debug("forceRelease.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setInt(1, LOCK_ID);
			int updated = st.executeUpdate();
			ConnectionUtil.doCommitIfNotAutocommit(conn);
			return updated;
		}
	}

	public LockInfo getLockInfo(Connection conn) throws SQLException {
		String sql = "select locked_at, locked_by from "
				+ (schemaName!=null?schemaName+".":"") + tableName
				+ " where id = ?";
		log.debug("getLockInfo.sql: "+sql);
		try (PreparedStatement st = conn.prepareStatement(sql)) {
			st.setInt(1, LOCK_ID);
			try (ResultSet rs = st.executeQuery()) {
				if(rs.next()) {
					return new LockInfo(rs.getTimestamp(1), rs.getString(2));
				}
			}
		}
		return null;
	}

}
