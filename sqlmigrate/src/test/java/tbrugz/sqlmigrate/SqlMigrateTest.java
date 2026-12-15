package tbrugz.sqlmigrate;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

import org.junit.Assert;
import org.junit.Test;

//import tbrugz.sqldump.sqlrun.QueryDumper;

public class SqlMigrateTest {

	String sqlShowTables = "select table_schema, table_name from INFORMATION_SCHEMA.TABLES";
	String sqlCountTables = "select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC'";

	@Test
	public void testSetup() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig1;DB_CLOSE_DELAY=-1";
		String[] args = {"-propfile=src/test/resources/sqlmigrate1.properties", "setup"};
		SqlMigrate.main(args);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			//QueryDumper.simplerRSDump(conn.createStatement().executeQuery(sqlShowTables));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));
		}
	}
	
	@Test
	public void testStatus0() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig2;DB_CLOSE_DELAY=-1";
		String[] args = {"status"};
		String[] propArr = {
			"sqlmigrate.dburl="+jdbcUrl,
			};
		Properties prop = new Properties();
		TestUtil.setProperties(prop, propArr);
		
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(args, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(0, TestUtil.get1stValue(conn, sqlCountTables));
		}
	}
	
	@Test
	public void testSetupAndMigrate() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig3;DB_CLOSE_DELAY=-1";
		String[] args = {"setup-and-migrate"};
		String[] propArr = {
			"sqlmigrate.dburl="+jdbcUrl,
			"sqlmigrate.migrations-dir=src/test/resources/migration1"
			};
		Properties prop = new Properties();
		TestUtil.setProperties(prop, propArr);
		
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(args, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			//QueryDumper.simplerRSDump(conn.createStatement().executeQuery(sqlShowTables));
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables)); //ETC, EMP, DEPT, SQLMIGRATE_HISTORY
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from DEPT"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select count(*) from EMP"));
		}
	}
}
