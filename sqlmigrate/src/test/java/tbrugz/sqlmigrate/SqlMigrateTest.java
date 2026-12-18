package tbrugz.sqlmigrate;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

import org.junit.Assert;
import org.junit.Test;

//import tbrugz.sqldump.sqlrun.QueryDumper;

public class SqlMigrateTest {

	final static String sqlShowTables = "select table_schema, table_name from INFORMATION_SCHEMA.TABLES";
	final static String sqlCountTables = "select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC'";
	final static String resourcesDir = "src/test/resources";
	final static String[] statusArgs = {"status"};
	final static String[] setupArgs = {"setup"};
	final static String[] setupAndMigrateArgs = {"setup-and-migrate"};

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
		String[] propArr = {
			"sqlmigrate.dburl="+jdbcUrl,
			};
		Properties prop = TestUtil.createProperties(propArr);
		
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(statusArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(0, TestUtil.get1stValue(conn, sqlCountTables));
		}
	}
	
	@Test
	public void testSetupAndMigrate() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig3;DB_CLOSE_DELAY=-1";
		String[] propArr = {
			"sqlmigrate.dburl="+jdbcUrl,
			"sqlmigrate.migrations-dir="+resourcesDir+"/migration1"
			};
		Properties prop = TestUtil.createProperties(propArr);
		
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(setupAndMigrateArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			//QueryDumper.simplerRSDump(conn.createStatement().executeQuery(sqlShowTables));
			//QueryDumper.simplerRSDump(conn.createStatement().executeQuery("select * from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables)); //ETC, EMP, DEPT, SQLMIGRATE_HISTORY
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from DEPT"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select count(*) from EMP"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from ETC"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			
			Path newMigrationPath = Paths.get(resourcesDir+"/migration1/2026-04-01_xyz.sql");
			String sql = "create table xyz ( id integer not null, description varchar(1000) )";
			Files.write(newMigrationPath, sql.getBytes(StandardCharsets.UTF_8));
			try {
				sqlm.doMain(setupAndMigrateArgs, prop, null);
				Assert.assertEquals(4+1, TestUtil.get1stValue(conn, sqlCountTables)); //ETC, EMP, DEPT, SQLMIGRATE_HISTORY
				Assert.assertEquals(5+1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			}
			finally {
				Files.deleteIfExists(newMigrationPath);
			}

			sqlm.doMain(statusArgs, prop, null);
			Assert.assertEquals(5, TestUtil.get1stValue(conn, sqlCountTables));
		}
	}

	
	@Test
	public void testSetupBaseline() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig4;DB_CLOSE_DELAY=-1";
		String[] propArr = {
			"sqlmigrate.dburl="+jdbcUrl,
			"sqlmigrate.migrations-dir="+resourcesDir+"/migration1"
			};
		Properties prop = TestUtil.createProperties(propArr);
		
		SqlMigrate sqlm = new SqlMigrate();
		sqlm.doMain(setupAndMigrateArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables)); //ETC, EMP, DEPT, SQLMIGRATE_HISTORY
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			conn.createStatement().execute("drop table SQLMIGRATE_HISTORY");
			Assert.assertEquals(3, TestUtil.get1stValue(conn, sqlCountTables)); //ETC, EMP, DEPT, SQLMIGRATE_HISTORY
			String[] propBaselineArr = {
					//"sqlmigrate.dburl="+jdbcUrl,
					"sqlmigrate.baseline=true",
					"sqlmigrate.migrations-dir="+resourcesDir+"/migration1"
					};
			sqlm.doMain(setupArgs, TestUtil.createProperties(propBaselineArr), conn);
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
	}
}
