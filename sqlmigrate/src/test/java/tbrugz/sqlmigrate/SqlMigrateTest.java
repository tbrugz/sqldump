package tbrugz.sqlmigrate;

import java.io.File;
import java.io.FileOutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.jar.JarOutputStream;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

//import tbrugz.sqldump.sqlrun.QueryDumper;

public class SqlMigrateTest {

	final static String sqlShowTables = "select table_schema, table_name from INFORMATION_SCHEMA.TABLES";
	final static String sqlCountTables = "select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC'";
	final static String resourcesDir = "src/test/resources";
	final static String[] statusArgs = {"status"};
	final static String[] setupArgs = {"setup"};
	final static String[] migrateArgs = {"migrate"};
	final static String[] setupAndMigrateArgs = {"setup-and-migrate"};
	final static String[] validateArgs = {"validate"};
	final static String[] repairArgs = {"repair"};
	final static String[] undoArgs = {"undo"};

	@Rule
	public TemporaryFolder tempFolder = new TemporaryFolder();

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

	/** @implNote Test generated by LLM agent */
	@Test
	public void testRepeatableMigrations() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep1;DB_CLOSE_DELAY=-1";
		File repDir = tempFolder.newFolder("rep1");
		Path r1 = repDir.toPath().resolve("r1_view.sql");
		Path r2 = repDir.toPath().resolve("r2_data.sql");
		Files.write(r1, "create or replace view v_emp_count as select count(*) as cnt from emp;".getBytes(StandardCharsets.UTF_8));
		Files.write(r2, "insert into etc (id, description) values (1, 'v1');".getBytes(StandardCharsets.UTF_8));

		String[] propArr = {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + resourcesDir + "/migration1",
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		};
		Properties prop = TestUtil.createProperties(propArr);

		// initial setup + migrate (versioned + repeatables)
		new SqlMigrate().doMain(setupAndMigrateArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(5, TestUtil.get1stValue(conn, "select cnt from v_emp_count"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from etc where description = 'v1'"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null and crc32 is not null"));

			// re-run migrate with unchanged repeatables: r2_data.sql must be skipped (otherwise PK violation)
			new SqlMigrate().doMain(migrateArgs, prop, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from etc"));

			// modify r2_data.sql (changes CRC32) and run status + dry-run migrate
			long oldCrc = TestUtil.get1stLongValue(conn, "select crc32 from SQLMIGRATE_HISTORY where script = 'r2_data.sql'");
			Files.write(r2, "update etc set description = 'v2' where id = 1;".getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(statusArgs, prop, null);

			Properties dryRunProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + resourcesDir + "/migration1",
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.dry-run=true"
			});
			new SqlMigrate().doMain(migrateArgs, dryRunProp, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from etc where description = 'v1'"));

			// run real migrate: r2_data.sql re-executes and checksum updates
			new SqlMigrate().doMain(migrateArgs, prop, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from etc where description = 'v2'"));
			long newCrc = TestUtil.get1stLongValue(conn, "select crc32 from SQLMIGRATE_HISTORY where script = 'r2_data.sql'");
			Assert.assertNotEquals(oldCrc, newCrc);

			// add a new repeatable script: dry-run does not execute, real migrate does
			Path r3 = repDir.toPath().resolve("r3_extra.sql");
			Files.write(r3, "insert into etc (id, description) values (2, 'extra');".getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(migrateArgs, dryRunProp, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from etc"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			new SqlMigrate().doMain(migrateArgs, prop, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from etc"));
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// delete r3_extra.sql from FS: status warns, migrate throws with failonerror=true, passes with failonerror=false
			Files.delete(r3);
			new SqlMigrate().doMain(statusArgs, prop, null);
			try {
				new SqlMigrate().doMain(migrateArgs, prop, null);
				Assert.fail("Expected IllegalStateException for executed repeatable missing from FS");
			}
			catch(IllegalStateException expected) {
				// expected
			}

			Properties noFailProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + resourcesDir + "/migration1",
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			});
			new SqlMigrate().doMain(migrateArgs, noFailProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSetupBaselineRepeatables() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep2;DB_CLOSE_DELAY=-1";
		File repDir = tempFolder.newFolder("rep2");
		Path r1 = repDir.toPath().resolve("r1.sql");
		Path r2 = repDir.toPath().resolve("r2.sql");
		Files.write(r1, "create table rep_should_not_exist (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(r2, "create table rep_should_not_exist2 (id integer);".getBytes(StandardCharsets.UTF_8));

		// dry-run before migration table exists: cannot baseline
		Properties dryRunAll = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
			"sqlmigrate.baseline-repeatables=all",
			"sqlmigrate.dry-run=true"
		});
		new SqlMigrate().doMain(setupArgs, dryRunAll, null);

		// create migration table
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl
		}), null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// dry-run baseline-repeatables=all does not insert rows
			new SqlMigrate().doMain(setupArgs, dryRunAll, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// baseline-repeatables=all saves repeatables without executing scripts
			Properties baselineAll = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.baseline-repeatables=all"
			});
			new SqlMigrate().doMain(setupArgs, baselineAll, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null and crc32 is not null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables)); // only SQLMIGRATE_HISTORY

			// delete r2 from FS and re-run baseline-repeatables=all (logs missing FS script)
			Files.delete(r2);
			new SqlMigrate().doMain(setupArgs, baselineAll, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// dry-run baseline-repeatables=none leaves rows intact
			Properties dryRunNone = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.baseline-repeatables=none",
				"sqlmigrate.dry-run=true"
			});
			new SqlMigrate().doMain(setupArgs, dryRunNone, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// baseline-repeatables=none removes all unversioned rows
			Properties baselineNone = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.baseline-repeatables=none"
			});
			new SqlMigrate().doMain(setupArgs, baselineNone, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test(expected = IllegalArgumentException.class)
	public void testSetupBaselineRepeatablesInvalidValue() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep3;DB_CLOSE_DELAY=-1";
		Properties prop = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.baseline-repeatables=invalid"
		});
		new SqlMigrate().doMain(setupArgs, prop, null);
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testRepeatableMigrationSqlError() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep4;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_empty");
		File repDir = tempFolder.newFolder("rep_err");
		Files.write(repDir.toPath().resolve("r_bad.sql"), "insert into nonexistent_table values (1);".getBytes(StandardCharsets.UTF_8));

		Properties prop = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		});
		new SqlMigrate().doMain(setupArgs, prop, null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// failonerror=true (default): throws RuntimeException wrapping SQLException and rolls back
			try {
				new SqlMigrate().doMain(migrateArgs, prop, null);
				Assert.fail("Expected RuntimeException on failing repeatable SQL");
			}
			catch(RuntimeException expected) {
				// expected
			}
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// failonerror=false: logs warning, rolls back, does not throw
			Properties noFailProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			});
			new SqlMigrate().doMain(migrateArgs, noFailProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSetupBaselineWithVersionAndDryRun() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_base1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_base1");
		Path m1 = migDir.toPath().resolve("2026-01-01_t1.sql");
		Path m2 = migDir.toPath().resolve("2026-02-01_t2.sql");
		Path m3 = migDir.toPath().resolve("2026-03-01_t3.sql");
		Files.write(m1, "create table t1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(m2, "create table t2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(m3, "create table t3 (id integer);".getBytes(StandardCharsets.UTF_8));

		// dry-run before migration table exists: cannot baseline and does not create table
		Properties dryRunV2 = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.baseline=true",
			"sqlmigrate.baseline-version=2026.2.1",
			"sqlmigrate.dry-run=true"
		});
		new SqlMigrate().doMain(setupArgs, dryRunV2, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(0, TestUtil.get1stValue(conn, sqlCountTables));

			// create migration table
			new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));

			// dry-run baseline with version: no rows inserted
			new SqlMigrate().doMain(setupArgs, dryRunV2, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// baseline up to 2026.2.1: inserts 2 rows, ignores 2026.3.1, does not execute scripts
			Properties baselineV2 = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true",
				"sqlmigrate.baseline-version=2026.2.1"
			});
			new SqlMigrate().doMain(setupArgs, baselineV2, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));

			// lower baseline-version to 2026.1.1: dry-run keeps 2 rows, real run removes 2026.2.1
			Properties dryRunV1 = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true",
				"sqlmigrate.baseline-version=2026.1.1",
				"sqlmigrate.dry-run=true"
			});
			new SqlMigrate().doMain(setupArgs, dryRunV1, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			Properties baselineV1 = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true",
				"sqlmigrate.baseline-version=2026.1.1"
			});
			new SqlMigrate().doMain(setupArgs, baselineV1, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// delete 2026-01-01_t1.sql from FS: status warns, dry-run keeps row, real baseline removes DB-only entry
			Files.delete(m1);
			new SqlMigrate().doMain(statusArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
			}), null);

			new SqlMigrate().doMain(setupArgs, dryRunV1, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			new SqlMigrate().doMain(setupArgs, baselineV1, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testDuplicateVersions() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_dup1;DB_CLOSE_DELAY=-1";
		File dupDir = tempFolder.newFolder("mig_dup1");
		Files.write(dupDir.toPath().resolve("1.0_a.sql"), "create table dup_a (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(dupDir.toPath().resolve("1.0_b.sql"), "create table dup_b (id integer);".getBytes(StandardCharsets.UTF_8));

		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl
		}), null);

		Properties prop = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dupDir.getAbsolutePath()
		});
		Properties noFailProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dupDir.getAbsolutePath(),
			"sqlmigrate.failonerror=false"
		});
		Properties baselineProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dupDir.getAbsolutePath(),
			"sqlmigrate.baseline=true"
		});
		Properties baselineNoFailProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dupDir.getAbsolutePath(),
			"sqlmigrate.baseline=true",
			"sqlmigrate.failonerror=false"
		});

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// status logs duplicates without throwing
			new SqlMigrate().doMain(statusArgs, prop, null);

			// baseline with duplicates: throws with failonerror=true, skips with failonerror=false
			try {
				new SqlMigrate().doMain(setupArgs, baselineProp, null);
				Assert.fail("Expected IllegalStateException on duplicate versions in baseline");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			new SqlMigrate().doMain(setupArgs, baselineNoFailProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// migrate with duplicates: throws with failonerror=true, skips with failonerror=false
			try {
				new SqlMigrate().doMain(migrateArgs, prop, null);
				Assert.fail("Expected IllegalStateException on duplicate versions in migrate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			new SqlMigrate().doMain(migrateArgs, noFailProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testMigrateGuardsAndSqlError() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_err1;DB_CLOSE_DELAY=-1";
		File errDir = tempFolder.newFolder("mig_err1");
		Files.write(errDir.toPath().resolve("1.0_ok.sql"), "create table ok_tbl (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(errDir.toPath().resolve("2.0_bad.sql"), "insert into nonexistent_table values (1);".getBytes(StandardCharsets.UTF_8));

		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl
		}), null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// migrate with baseline=true: throws with failonerror=true, returns with failonerror=false
			try {
				new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
					"sqlmigrate.baseline=true"
				}), null);
				Assert.fail("Expected IllegalArgumentException when baseline=true in migrate");
			}
			catch(IllegalArgumentException expected) {
				// expected
			}
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
				"sqlmigrate.baseline-version=1.0",
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// migrate with baseline-repeatables: throws with failonerror=true, returns with failonerror=false
			try {
				new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
					"sqlmigrate.baseline-repeatables=all"
				}), null);
				Assert.fail("Expected IllegalArgumentException when baseline-repeatables set in migrate");
			}
			catch(IllegalArgumentException expected) {
				// expected
			}
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
				"sqlmigrate.baseline-repeatables=all",
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// dry-run migrate does not execute scripts or save history
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
				"sqlmigrate.dry-run=true"
			}), null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));

			// real migrate with failonerror=true: 1.0_ok commits, 2.0_bad fails and rolls back
			try {
				new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath()
				}), null);
				Assert.fail("Expected RuntimeException on failing SQL migration");
			}
			catch(RuntimeException expected) {
				// expected
			}
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables)); // SQLMIGRATE_HISTORY + OK_TBL

			// re-run with failonerror=false: 1.0_ok skipped, 2.0_bad rolls back without throwing
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
		// setup-and-migrate with baseline properties fails fast before touching the DB
		String jdbcUrl2 = "jdbc:h2:mem:mig_err2;DB_CLOSE_DELAY=-1";
		try {
			new SqlMigrate().doMain(setupAndMigrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl2,
				"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
				"sqlmigrate.baseline=true"
			}), null);
			Assert.fail("Expected IllegalArgumentException when baseline=true in setup-and-migrate");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}
		new SqlMigrate().doMain(setupAndMigrateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl2,
			"sqlmigrate.migrations-dir=" + errDir.getAbsolutePath(),
			"sqlmigrate.baseline-repeatables=all",
			"sqlmigrate.failonerror=false"
		}), null);
		try(Connection conn2 = DriverManager.getConnection(jdbcUrl2)) {
			Assert.assertEquals(0, TestUtil.get1stValue(conn2, sqlCountTables));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testCliAndActionValidation() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_cli1;DB_CLOSE_DELAY=-1";
		String[] emptyArgs = new String[0];

		// action via property
		new SqlMigrate().doMain(emptyArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.action=setup"
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));
		}

		// missing action
		try {
			new SqlMigrate().doMain(emptyArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl
			}), null);
			Assert.fail("Expected IllegalStateException when action not set");
		}
		catch(IllegalStateException expected) {
			// expected
		}

		// unknown CLI action
		try {
			new SqlMigrate().doMain(new String[] { "unknown-action" }, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl
			}), null);
			Assert.fail("Expected IllegalArgumentException for unknown CLI action");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// duplicate CLI actions
		try {
			new SqlMigrate().doMain(new String[] { "setup", "status" }, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl
			}), null);
			Assert.fail("Expected IllegalArgumentException for multiple CLI actions");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// unknown property action
		try {
			new SqlMigrate().doMain(emptyArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.action=unknown-action"
			}), null);
			Assert.fail("Expected IllegalArgumentException for unknown property action");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// action set via both CLI arg and property
		try {
			new SqlMigrate().doMain(statusArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.action=setup"
			}), null);
			Assert.fail("Expected IllegalArgumentException when action set via both CLI and property");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testReuseSqlMigrateInstance() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_reuse1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_reuse1");
		Files.write(migDir.toPath().resolve("2026-01-01_t1.sql"), "create table r_t1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2026-02-01_t2.sql"), "create table r_t2 (id integer);".getBytes(StandardCharsets.UTF_8));

		SqlMigrate sqlm = new SqlMigrate();

		// 1. setup with dry-run=true and baseline=true
		sqlm.doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.baseline=true",
			"sqlmigrate.baseline-version=2026.1.1",
			"sqlmigrate.dry-run=true"
		}), null);

		// 2. reuse same instance for real setup + baseline (dry-run must not leak)
		sqlm.doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.baseline=true",
			"sqlmigrate.baseline-version=2026.1.1"
		}), null);

		// 3. reuse same instance for migrate (baseline & baseline-version must not leak)
		sqlm.doMain(migrateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
		}), null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// r_t1 was baselined (not executed), r_t2 was migrated (executed)
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables)); // SQLMIGRATE_HISTORY + R_T2
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testFindUnmatchedChecksumScripts() {
		Migration dbSame = new Migration(null, "same.sql", 10L);
		Migration fsSame = new Migration(null, "same.sql", 10L);
		Migration dbDiff = new Migration(null, "diff.sql", 10L);
		Migration fsDiff = new Migration(null, "diff.sql", 20L);
		List<Migration> umd = Arrays.asList(dbSame, dbDiff);
		List<Migration> umfs = Arrays.asList(fsSame, fsDiff);

		Set<String> unmatched = SqlMigrate.findUnmatchedChecksumScripts(
			umd, umfs, new java.util.TreeSet<>(Arrays.asList("same.sql", "diff.sql")), true);
		Assert.assertEquals(Collections.singleton("diff.sql"), unmatched);

		// missing/duplicate entries in DB or FS: skipped when failOnError=false, throw when failOnError=true
		List<Migration> dupDb = Arrays.asList(dbSame, dbSame);
		Assert.assertTrue(SqlMigrate.findUnmatchedChecksumScripts(
			dupDb, Collections.singletonList(fsSame), Collections.singleton("same.sql"), false).isEmpty());
		try {
			SqlMigrate.findUnmatchedChecksumScripts(
				dupDb, Collections.singletonList(fsSame), Collections.singleton("same.sql"), true);
			Assert.fail("Expected IllegalStateException for duplicate DB script");
		}
		catch(IllegalStateException expected) {
			// expected
		}

		List<Migration> dupFs = Arrays.asList(fsSame, fsSame);
		Assert.assertTrue(SqlMigrate.findUnmatchedChecksumScripts(
			Collections.singletonList(dbSame), dupFs, Collections.singleton("same.sql"), false).isEmpty());
		try {
			SqlMigrate.findUnmatchedChecksumScripts(
				Collections.singletonList(dbSame), dupFs, Collections.singleton("same.sql"), true);
			Assert.fail("Expected IllegalStateException for duplicate FS script");
		}
		catch(IllegalStateException expected) {
			// expected
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testMigrateTargetVersionAndMaxMigrations() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_lim1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_lim1");
		File repDir = tempFolder.newFolder("rep_lim1");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table lt1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table lt2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_t3.sql"), "create table lt3 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("4.0_t4.sql"), "create table lt4 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(repDir.toPath().resolve("r1.sql"), "create table lrep (id integer);".getBytes(StandardCharsets.UTF_8));

		SqlMigrate sqlm = new SqlMigrate();

		// 1. max-migrations=0: skips all versioned migrations, still runs repeatable migration
		sqlm.doMain(setupAndMigrateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
			"sqlmigrate.max-migrations=0"
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables)); // SQLMIGRATE_HISTORY + LREP

			// 2. target-version=2.0 (inclusive) with max-migrations=1: runs only 1.0
			sqlm.doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.target-version=2.0",
				"sqlmigrate.max-migrations=1"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(3, TestUtil.get1stValue(conn, sqlCountTables)); // + LT1

			// 3. target-version=2.0 (inclusive) without max-migrations: runs 2.0, skips 3.0 and 4.0
			sqlm.doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.target-version=2.0"
			}), null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables)); // + LT2

			// 4. max-migrations=1: runs only 3.0 (already executed 1.0 & 2.0 don't count toward cap)
			sqlm.doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.max-migrations=1"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, sqlCountTables)); // + LT3

			// 5. no limits on same reused instance: runs remaining 4.0 (target-version/max-migrations did not leak)
			sqlm.doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
			}), null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(6, TestUtil.get1stValue(conn, sqlCountTables)); // + LT4
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testMigrateInvalidTargetVersionAndMaxMigrations() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_lim_err;DB_CLOSE_DELAY=-1";
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl
		}), null);

		// negative max-migrations
		try {
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.max-migrations=-1"
			}), null);
			Assert.fail("Expected IllegalArgumentException for negative max-migrations");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// invalid target-version
		try {
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.target-version=not-a-version"
			}), null);
			Assert.fail("Expected IllegalArgumentException for invalid target-version");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testValidateAndVersionedChecksums() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_val1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_val1");
		File repDir = tempFolder.newFolder("rep_val1");
		String t1Content = "create table vt1 (id integer);";
		String t2Content = "create table vt2 (id integer);";
		Path m1 = migDir.toPath().resolve("1.0_t1.sql");
		Path m2 = migDir.toPath().resolve("2.0_t2.sql");
		Path r1 = repDir.toPath().resolve("r1.sql");
		Files.write(m1, t1Content.getBytes(StandardCharsets.UTF_8));
		Files.write(m2, t2Content.getBytes(StandardCharsets.UTF_8));
		Files.write(r1, "create or replace view v_vt1 as select * from vt1;".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		});

		// 1. validate before setup (missing history table): fails with failonerror=true, passes with failonerror=false
		try {
			new SqlMigrate().doMain(validateArgs, baseProp, null);
			Assert.fail("Expected IllegalStateException when migration table does not exist");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.failonerror=false"
		}), null);

		// 2. setup-and-migrate persists non-null crc32 for versioned migrations
		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null and crc32 is not null"));

			// 3. validate passes on clean DB
			new SqlMigrate().doMain(validateArgs, baseProp, null);

			// 4. modified repeatable script is NOT a validation error
			Files.write(r1, "create or replace view v_vt1 as select id from vt1;".getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(validateArgs, baseProp, null);

			// 5. deleted repeatable script IS a validation error
			Files.delete(r1);
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException when applied repeatable is missing from FS");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Files.write(r1, "create or replace view v_vt1 as select id from vt1;".getBytes(StandardCharsets.UTF_8));

			// 6. legacy DB row with NULL crc32 logs warning but does not fail validation
			long savedCrc1 = TestUtil.get1stLongValue(conn, "select crc32 from SQLMIGRATE_HISTORY where version = '1.0'");
			conn.createStatement().executeUpdate("update SQLMIGRATE_HISTORY set crc32 = null where version = '1.0'");
			new SqlMigrate().doMain(validateArgs, baseProp, null);
			conn.createStatement().executeUpdate("update SQLMIGRATE_HISTORY set crc32 = " + savedCrc1 + " where version = '1.0'");

			// 7. modified applied versioned script fails validate & blocks migrate when validate-on-migrate=true
			Files.write(m1, (t1Content + "\n-- tampered").getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(statusArgs, baseProp, null); // status logs warning, does not throw

			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on versioned checksum mismatch");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);

			// add pending 3.0_t3.sql: migrate aborts before running 3.0 when validate-on-migrate=true
			Path m3 = migDir.toPath().resolve("3.0_t3.sql");
			Files.write(m3, "create table vt3 (id integer);".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(migrateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException from validate-on-migrate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// validate-on-migrate=true with failonerror=false still aborts without executing 3.0
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// validate-on-migrate=false bypasses validation and runs 3.0
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.validate-on-migrate=false"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// restore m1: validate passes again
			Files.write(m1, t1Content.getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(validateArgs, baseProp, null);

			// 8. renamed applied versioned script (same content/CRC32) fails validate
			Path m2Renamed = migDir.toPath().resolve("2.0_t2_renamed.sql");
			Files.move(m2, m2Renamed);
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on renamed applied versioned script");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Files.move(m2Renamed, m2);

			// 9. deleted applied versioned script fails validate
			Files.delete(m3);
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException when applied versioned script is missing from FS");
			}
			catch(IllegalStateException expected) {
				// expected
			}
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testValidateDuplicateVersionsAndBaselineChecksums() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_val2;DB_CLOSE_DELAY=-1";
		File dir = tempFolder.newFolder("mig_val2");
		Path m1 = dir.toPath().resolve("1.0_a.sql");
		Files.write(m1, "create table vda (id integer);".getBytes(StandardCharsets.UTF_8));

		// baseline saves non-null crc32 for versioned scripts
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dir.getAbsolutePath(),
			"sqlmigrate.baseline=true"
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null and crc32 is not null"));
		}

		// duplicate version on FS fails validate
		Files.write(dir.toPath().resolve("1.0_b.sql"), "create table vdb (id integer);".getBytes(StandardCharsets.UTF_8));
		try {
			new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + dir.getAbsolutePath()
			}), null);
			Assert.fail("Expected IllegalStateException on duplicate versions in validate");
		}
		catch(IllegalStateException expected) {
			// expected
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testOutOfOrderMigrationGuard() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_ooo1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_ooo1");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table ooo_t1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_t3.sql"), "create table ooo_t3 (id integer);".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
		});

		// apply 1.0 and 3.0
		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// add out-of-order 2.0 and in-order 4.0
			Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table ooo_t2 (id integer);".getBytes(StandardCharsets.UTF_8));
			Files.write(migDir.toPath().resolve("4.0_t4.sql"), "create table ooo_t4 (id integer);".getBytes(StandardCharsets.UTF_8));

			// status warns without throwing
			new SqlMigrate().doMain(statusArgs, baseProp, null);

			// validate fails when allow-out-of-order=false (default), passes when true
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on out-of-order pending migration in validate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Properties allowProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.allow-out-of-order=true"
			});
			new SqlMigrate().doMain(validateArgs, allowProp, null);

			// migrate fails when allow-out-of-order=false and does not execute 2.0 or 4.0
			try {
				new SqlMigrate().doMain(migrateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on out-of-order pending migration in migrate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// migrate with allow-out-of-order=false and failonerror=false returns without executing
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// migrate with allow-out-of-order=true executes both 2.0 and 4.0
			SqlMigrate sqlm = new SqlMigrate();
			sqlm.doMain(migrateArgs, allowProp, null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, sqlCountTables)); // SQLMIGRATE_HISTORY + ooo_t1..t4

			// subsequent validate (with default allow-out-of-order=false) passes
			sqlm.doMain(validateArgs, baseProp, null);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testRepairChecksumsRenamesAndDryRun() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep_fix1;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_rep_fix1");
		File repDir = tempFolder.newFolder("rep_rep_fix1");
		Path m1 = migDir.toPath().resolve("1.0_t1.sql");
		Path m2 = migDir.toPath().resolve("2.0_t2.sql");
		Path r1 = repDir.toPath().resolve("r1.sql");
		Files.write(m1, "create table rft1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(m2, "create table rft2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(r1, "create or replace view v_rft1 as select * from rft1;".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		});

		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			long origRepCrc = TestUtil.get1stLongValue(conn, "select crc32 from SQLMIGRATE_HISTORY where script = 'r1.sql'");

			// introduce legacy NULL crc32 on 1.0, modify + rename 2.0, and modify repeatable r1.sql
			conn.createStatement().executeUpdate("update SQLMIGRATE_HISTORY set crc32 = null where version = '1.0'");
			Path m2Renamed = migDir.toPath().resolve("2.0_t2_renamed.sql");
			Files.move(m2, m2Renamed);
			Files.write(m2Renamed, "create table rft2 (id integer);\n-- edited".getBytes(StandardCharsets.UTF_8));
			Files.write(r1, "create or replace view v_rft1 as select id from rft1;".getBytes(StandardCharsets.UTF_8));

			// 1. dry-run repair changes nothing
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.dry-run=true"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version = '1.0' and crc32 is null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where script = '2.0_t2.sql'"));

			// 2. repair-versions=1.0 backfills only 1.0 checksum; 2.0 remains untouched
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repair-versions=1.0"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version = '1.0' and crc32 is not null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where script = '2.0_t2.sql'"));

			// 3. repair-script-names=true with repair-checksums=false updates 2.0 script name only
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repair-checksums=false",
				"sqlmigrate.repair-script-names=true"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where script = '2.0_t2_renamed.sql'"));
			// validate still fails because 2.0 checksum is still old
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException because 2.0 checksum is still mismatched");
			}
			catch(IllegalStateException expected) {
				// expected
			}

			// 4. default repair updates 2.0 checksum, leaves modified repeatable r1.sql checksum untouched, and validate passes
			new SqlMigrate().doMain(repairArgs, baseProp, null);
			Assert.assertEquals(origRepCrc, TestUtil.get1stLongValue(conn, "select crc32 from SQLMIGRATE_HISTORY where script = 'r1.sql'"));
			new SqlMigrate().doMain(validateArgs, baseProp, null);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testRepairRemoveMissing() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep_fix2;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_rep_fix2");
		File repDir = tempFolder.newFolder("rep_rep_fix2");
		Path m1 = migDir.toPath().resolve("1.0_t1.sql");
		Path m2 = migDir.toPath().resolve("2.0_t2.sql");
		Path r1 = repDir.toPath().resolve("r1.sql");
		Files.write(m1, "create table rmt1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(m2, "create table rmt2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(r1, "create or replace view v_rmt1 as select * from rmt1;".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		});

		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		Files.delete(m2);
		Files.delete(r1);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// default repair (repair-remove-missing=false) does not delete missing rows
			new SqlMigrate().doMain(repairArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// dry-run with repair-remove-missing=true does not delete missing rows
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.repair-remove-missing=true",
				"sqlmigrate.dry-run=true"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// scoped with repair-versions=2.0: removes 2.0 only, skips unversioned r1.sql
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.repair-remove-missing=true",
				"sqlmigrate.repair-versions=2.0"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// unscoped with repair-remove-missing=true: removes missing repeatable r1.sql, validate now passes
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.repair-remove-missing=true"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			new SqlMigrate().doMain(validateArgs, baseProp, null);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testRepairGuards() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_rep_err1;DB_CLOSE_DELAY=-1";
		File dir = tempFolder.newFolder("mig_rep_err1");
		Files.write(dir.toPath().resolve("1.0_a.sql"), "create table rga (id integer);".getBytes(StandardCharsets.UTF_8));

		// 1. repair with baseline=true fails
		try {
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + dir.getAbsolutePath(),
				"sqlmigrate.baseline=true"
			}), null);
			Assert.fail("Expected IllegalArgumentException when baseline=true in repair");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// 2. repair with invalid repair-versions fails
		try {
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + dir.getAbsolutePath(),
				"sqlmigrate.repair-versions=invalid-ver"
			}), null);
			Assert.fail("Expected IllegalArgumentException for invalid repair-versions");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// 3. repair before setup (missing history table): throws with failonerror=true, returns with failonerror=false
		try {
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + dir.getAbsolutePath()
			}), null);
			Assert.fail("Expected IllegalStateException when history table is missing");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dir.getAbsolutePath(),
			"sqlmigrate.failonerror=false"
		}), null);

		// 4. repair with duplicate FS versions: throws with failonerror=true, returns with failonerror=false
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl
		}), null);
		Files.write(dir.toPath().resolve("1.0_b.sql"), "create table rgb (id integer);".getBytes(StandardCharsets.UTF_8));
		try {
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + dir.getAbsolutePath()
			}), null);
			Assert.fail("Expected IllegalStateException on duplicate versions in repair");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + dir.getAbsolutePath(),
			"sqlmigrate.failonerror=false"
		}), null);
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSetupCustomMigrationTable() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_custom_tbl;DB_CLOSE_DELAY=-1";
		String customTable = "CUSTOM_MIG_HISTORY";
		File migDir = tempFolder.newFolder("mig_custom_tbl");
		Files.write(migDir.toPath().resolve("1.0_init.sql"), "create table ct1 (id integer);".getBytes(StandardCharsets.UTF_8));

		Properties prop = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migration-table=" + customTable,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
		});

		new SqlMigrate().doMain(setupArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = '" + customTable + "'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = 'SQLMIGRATE_HISTORY'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from " + customTable));

			// re-running setup is idempotent
			new SqlMigrate().doMain(setupArgs, prop, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));

			// migrate and validate work against the custom migration table
			new SqlMigrate().doMain(migrateArgs, prop, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from " + customTable));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables)); // CUSTOM_MIG_HISTORY + CT1
			new SqlMigrate().doMain(validateArgs, prop, null);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSetupAndMigrateCustomMigrationTable() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_custom_sam;DB_CLOSE_DELAY=-1";
		String customTable = "CUSTOM_SAM_HISTORY";
		File migDir = tempFolder.newFolder("mig_custom_sam");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table csam1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table csam2 (id integer);".getBytes(StandardCharsets.UTF_8));

		Properties prop = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migration-table=" + customTable,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
		});

		new SqlMigrate().doMain(setupAndMigrateArgs, prop, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(3, TestUtil.get1stValue(conn, sqlCountTables)); // CUSTOM_SAM_HISTORY + CSAM1 + CSAM2
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = '" + customTable + "'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = 'SQLMIGRATE_HISTORY'"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from " + customTable));

			// re-running setup-and-migrate is idempotent and validate passes
			new SqlMigrate().doMain(setupAndMigrateArgs, prop, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from " + customTable));
			new SqlMigrate().doMain(validateArgs, prop, null);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSetupAndMigrateWithLock() throws Exception {
		// 1. default (use-lock=false) does NOT create lock table
		String jdbcUrlNoLock = "jdbc:h2:mem:mig_no_lock;DB_CLOSE_DELAY=-1";
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlNoLock
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrlNoLock)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn, sqlCountTables));
			Assert.assertEquals(0, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = 'SQLMIGRATE_LOCK'"));
		}

		// 2. use-lock=true creates default SQLMIGRATE_LOCK, setup is idempotent, status logs unlocked
		String jdbcUrlDefLock = "jdbc:h2:mem:mig_def_lock;DB_CLOSE_DELAY=-1";
		Properties defLockProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlDefLock,
			"sqlmigrate.use-lock=true"
		});
		new SqlMigrate().doMain(setupArgs, defLockProp, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrlDefLock)) {
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables));
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = 'SQLMIGRATE_LOCK'"));
			// re-run setup (idempotent) and status
			new SqlMigrate().doMain(setupArgs, defLockProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, sqlCountTables));
			new SqlMigrate().doMain(statusArgs, defLockProp, null);
		}

		// 3. custom lock-table with setup-and-migrate, dry-run, baseline, and lock release on SQL error
		String jdbcUrlCustom = "jdbc:h2:mem:mig_custom_lock;DB_CLOSE_DELAY=-1";
		String customLockTable = "CUSTOM_MIG_LOCK";
		File migDir = tempFolder.newFolder("mig_custom_lock");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table lt1 (id integer);".getBytes(StandardCharsets.UTF_8));

		Properties customProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlCustom,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true",
			"sqlmigrate.lock-table=" + customLockTable
		});

		new SqlMigrate().doMain(setupAndMigrateArgs, customProp, null);
		try(Connection conn = DriverManager.getConnection(jdbcUrlCustom)) {
			Assert.assertEquals(3, TestUtil.get1stValue(conn, sqlCountTables)); // SQLMIGRATE_HISTORY + CUSTOM_MIG_LOCK + LT1
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = '" + customLockTable + "'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'PUBLIC' and TABLE_NAME = 'SQLMIGRATE_LOCK'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from " + customLockTable));

			// dry-run with use-lock=true works without writing to lock table
			Properties dryRunProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlCustom,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + customLockTable,
				"sqlmigrate.dry-run=true"
			});
			new SqlMigrate().doMain(migrateArgs, dryRunProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from " + customLockTable));

			// baseline with use-lock=true acquires and releases lock cleanly
			Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table lt2 (id integer);".getBytes(StandardCharsets.UTF_8));
			Properties baselineProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlCustom,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + customLockTable,
				"sqlmigrate.baseline=true"
			});
			new SqlMigrate().doMain(setupArgs, baselineProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from " + customLockTable));

			// failing migration still releases the lock
			Files.write(migDir.toPath().resolve("3.0_bad.sql"), "not valid sql syntax;".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(migrateArgs, customProp, null);
				Assert.fail("Expected RuntimeException on invalid migration SQL");
			}
			catch(RuntimeException expected) {
				// expected
			}
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from " + customLockTable));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testLockContentionWaitAndRepairRelease() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_lock_contention;DB_CLOSE_DELAY=-1";
		String lockTable = "MIG_LOCK_TEST";
		File migDir = tempFolder.newFolder("mig_lock_contention");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table lct1 (id integer);".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true",
			"sqlmigrate.lock-table=" + lockTable
		});

		// setup history + lock table
		new SqlMigrate().doMain(setupArgs, baseProp, null);

		try(Connection holderConn = DriverManager.getConnection(jdbcUrl)) {
			holderConn.setAutoCommit(false);
			MigrationLockDao lockDao = new MigrationLockDao(null, lockTable);
			Assert.assertTrue(lockDao.acquire(holderConn, "other-process"));

			// 1. migrate with lock-wait-seconds=0 and failonerror=true throws IllegalStateException
			try {
				new SqlMigrate().doMain(migrateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException when lock is held");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Assert.assertEquals(0, TestUtil.get1stValue(holderConn, "select count(*) from SQLMIGRATE_HISTORY"));

			// 2. migrate, baseline, repair with failonerror=false return without modifying DB
			Properties noFailProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + lockTable,
				"sqlmigrate.failonerror=false"
			});
			new SqlMigrate().doMain(migrateArgs, noFailProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(holderConn, "select count(*) from SQLMIGRATE_HISTORY"));

			Properties baselineNoFailProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + lockTable,
				"sqlmigrate.baseline=true",
				"sqlmigrate.failonerror=false"
			});
			new SqlMigrate().doMain(setupArgs, baselineNoFailProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(holderConn, "select count(*) from SQLMIGRATE_HISTORY"));

			new SqlMigrate().doMain(repairArgs, noFailProp, null);

			// 3. status & validate succeed while lock is held (validate warns if locked, does not fail)
			new SqlMigrate().doMain(statusArgs, baseProp, null);
			new SqlMigrate().doMain(validateArgs, baseProp, null);

			// 4. migrate with lock-wait-seconds=5 waits until background thread releases lock
			Thread releaser = new Thread(() -> {
				try {
					Thread.sleep(300);
					try(Connection relConn = DriverManager.getConnection(jdbcUrl)) {
						relConn.setAutoCommit(false);
						lockDao.release(relConn, "other-process");
					}
				}
				catch(Exception e) {
					throw new RuntimeException(e);
				}
			});
			releaser.start();

			Properties waitProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + lockTable,
				"sqlmigrate.lock-wait-seconds=5"
			});
			new SqlMigrate().doMain(migrateArgs, waitProp, null);
			releaser.join(5000);
			Assert.assertEquals(1, TestUtil.get1stValue(holderConn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertNull(lockDao.getLockInfo(holderConn));

			// 5. repair-release-lock: dry-run leaves lock held, real repair force-releases it
			Assert.assertTrue(lockDao.acquire(holderConn, "crashed-process"));
			Properties repairDryRunProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + lockTable,
				"sqlmigrate.repair-release-lock=true",
				"sqlmigrate.dry-run=true"
			});
			new SqlMigrate().doMain(repairArgs, repairDryRunProp, null);
			Assert.assertNotNull(lockDao.getLockInfo(holderConn));

			Properties repairReleaseProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.lock-table=" + lockTable,
				"sqlmigrate.repair-release-lock=true"
			});
			new SqlMigrate().doMain(repairArgs, repairReleaseProp, null);
			Assert.assertNull(lockDao.getLockInfo(holderConn));

			// subsequent migrate works
			Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table lct2 (id integer);".getBytes(StandardCharsets.UTF_8));
			new SqlMigrate().doMain(migrateArgs, baseProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(holderConn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertNull(lockDao.getLockInfo(holderConn));
		}

		// 6. repair-release-lock when lock table is missing fails with failonerror=true, returns with failonerror=false
		String jdbcUrlNoLockTbl = "jdbc:h2:mem:mig_lock_missing_repair;DB_CLOSE_DELAY=-1";
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlNoLockTbl
		}), null);
		try {
			new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlNoLockTbl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repair-release-lock=true"
			}), null);
			Assert.fail("Expected IllegalStateException when lock table does not exist");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(repairArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlNoLockTbl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repair-release-lock=true",
			"sqlmigrate.failonerror=false"
		}), null);

		// status with use-lock=true when lock table is missing still works (reports lock table needs changes)
		new SqlMigrate().doMain(statusArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlNoLockTbl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true"
		}), null);

		// validate with use-lock=true when lock table is missing fails with failonerror=true, returns with failonerror=false
		try {
			new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlNoLockTbl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true"
			}), null);
			Assert.fail("Expected IllegalStateException in validate when lock table is missing");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlNoLockTbl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true",
			"sqlmigrate.failonerror=false"
		}), null);

		// 7. negative lock-wait-seconds throws IllegalArgumentException
		try {
			new SqlMigrate().doMain(statusArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.lock-wait-seconds=-1"
			}), null);
			Assert.fail("Expected IllegalArgumentException for negative lock-wait-seconds");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testAuditMetadataInHistoryTable() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_audit_meta;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_audit_v");
		File repDir = tempFolder.newFolder("mig_audit_r");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table at1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(repDir.toPath().resolve("r1.sql"), "create or replace view av1 as select 1 as c;".getBytes(StandardCharsets.UTF_8));

		// 1. default installed-by (auto-resolved) + setup-and-migrate (versioned & repeatable)
		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath()
		});
		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);

		MigrationDao dao = new MigrationDao(null, SqlMigrate.DEFAULT_MIGRATION_TABLE);
		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// idempotency: second diff on history table has 0 diffs
			Assert.assertEquals(0, tbrugz.sqlmigrate.util.SchemaUtils.diffModel(conn, null, SqlMigrate.DEFAULT_MIGRATION_TABLE).getDiffListSize());

			List<Migration> vMigs = dao.listVersionedMigrations(conn);
			Assert.assertEquals(1, vMigs.size());
			Migration m1 = vMigs.get(0);
			Assert.assertNotNull(m1.getInstalledOn());
			Assert.assertNotNull(m1.getInstalledBy());
			Assert.assertFalse(m1.getInstalledBy().isEmpty());
			Assert.assertNotNull(m1.getExecutionTime());
			Assert.assertTrue(m1.getExecutionTime() >= 0L);
			Assert.assertEquals(Migration.STATUS_EXECUTED, m1.getRunStatus());

			List<Migration> rMigs = dao.listUnversionedMigrations(conn);
			Assert.assertEquals(1, rMigs.size());
			Migration r1Orig = rMigs.get(0);
			Assert.assertNotNull(r1Orig.getInstalledOn());
			Assert.assertNotNull(r1Orig.getInstalledBy());
			Assert.assertNotNull(r1Orig.getExecutionTime());
			Assert.assertTrue(r1Orig.getExecutionTime() >= 0L);
			Assert.assertEquals(Migration.STATUS_EXECUTED, r1Orig.getRunStatus());

			// 2. custom installed-by + updated repeatable
			Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table at2 (id integer);".getBytes(StandardCharsets.UTF_8));
			Files.write(repDir.toPath().resolve("r1.sql"), "create or replace view av1 as select 2 as c;".getBytes(StandardCharsets.UTF_8));
			Properties customUserProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
				"sqlmigrate.installed-by=ci-deployer"
			});
			new SqlMigrate().doMain(migrateArgs, customUserProp, null);

			vMigs = dao.listVersionedMigrations(conn);
			Assert.assertEquals(2, vMigs.size());
			Migration m2 = vMigs.get(1);
			Assert.assertEquals("ci-deployer", m2.getInstalledBy());
			Assert.assertEquals(Migration.STATUS_EXECUTED, m2.getRunStatus());
			Assert.assertNotNull(m2.getInstalledOn());
			Assert.assertTrue(m2.getExecutionTime() >= 0L);

			Migration r1Updated = dao.listUnversionedMigrations(conn).get(0);
			Assert.assertEquals("ci-deployer", r1Updated.getInstalledBy());
			Assert.assertEquals(Migration.STATUS_EXECUTED, r1Updated.getRunStatus());
			Assert.assertNotNull(r1Updated.getInstalledOn());
			Assert.assertFalse(r1Updated.getInstalledOn().before(r1Orig.getInstalledOn()));
			Assert.assertNotEquals(r1Orig.getCrc32(), r1Updated.getCrc32());

			// 3. empty installed-by property stores SQL NULL
			Files.write(migDir.toPath().resolve("3.0_t3.sql"), "create table at3 (id integer);".getBytes(StandardCharsets.UTF_8));
			Properties emptyUserProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.installed-by="
			});
			new SqlMigrate().doMain(migrateArgs, emptyUserProp, null);

			vMigs = dao.listVersionedMigrations(conn);
			Assert.assertEquals(3, vMigs.size());
			Migration m3 = vMigs.get(2);
			Assert.assertNull(m3.getInstalledBy());
			Assert.assertNotNull(m3.getInstalledOn());
			Assert.assertTrue(m3.getExecutionTime() >= 0L);
			Assert.assertEquals(Migration.STATUS_EXECUTED, m3.getRunStatus());

			// 4. very long installed-by (> 100 chars) is truncated cleanly to 100 chars
			StringBuilder longUser = new StringBuilder();
			for(int i = 0; i < 120; i++) { longUser.append('x'); }
			Files.write(migDir.toPath().resolve("4.0_t4.sql"), "create table at4 (id integer);".getBytes(StandardCharsets.UTF_8));
			Properties longUserProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.installed-by=" + longUser.toString()
			});
			new SqlMigrate().doMain(migrateArgs, longUserProp, null);
			Migration m4 = dao.listVersionedMigrations(conn).get(3);
			Assert.assertEquals(100, m4.getInstalledBy().length());

			// 5. repair preserves original audit metadata (installed_on, installed_by, execution_time, run_status)
			Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table at2 (id integer, name varchar(10));".getBytes(StandardCharsets.UTF_8));
			Properties repairProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.installed-by=repair-user"
			});
			new SqlMigrate().doMain(repairArgs, repairProp, null);
			Migration m2AfterRepair = dao.listVersionedMigrations(conn).get(1);
			Assert.assertNotEquals(m2.getCrc32(), m2AfterRepair.getCrc32());
			Assert.assertEquals("ci-deployer", m2AfterRepair.getInstalledBy());
			Assert.assertEquals(m2.getInstalledOn(), m2AfterRepair.getInstalledOn());
			Assert.assertEquals(m2.getExecutionTime(), m2AfterRepair.getExecutionTime());
			Assert.assertEquals(Migration.STATUS_EXECUTED, m2AfterRepair.getRunStatus());
		}

		// 6. baseline & baseline-repeatables record STATUS_BASELINED and execution_time = 0 (and empty installed-by -> NULL)
		String jdbcUrlBase = "jdbc:h2:mem:mig_audit_baseline;DB_CLOSE_DELAY=-1";
		new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlBase,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repDir.getAbsolutePath(),
			"sqlmigrate.baseline=true",
			"sqlmigrate.baseline-version=2.0",
			"sqlmigrate.baseline-repeatables=all",
			"sqlmigrate.installed-by=baseline-user"
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrlBase)) {
			List<Migration> vBase = dao.listVersionedMigrations(conn);
			Assert.assertEquals(2, vBase.size());
			for(Migration m: vBase) {
				Assert.assertEquals(Migration.STATUS_BASELINED, m.getRunStatus());
				Assert.assertEquals(Long.valueOf(0L), m.getExecutionTime());
				Assert.assertEquals("baseline-user", m.getInstalledBy());
				Assert.assertNotNull(m.getInstalledOn());
			}
			List<Migration> rBase = dao.listUnversionedMigrations(conn);
			Assert.assertEquals(1, rBase.size());
			Assert.assertEquals(Migration.STATUS_BASELINED, rBase.get(0).getRunStatus());
			Assert.assertEquals(Long.valueOf(0L), rBase.get(0).getExecutionTime());
			Assert.assertEquals("baseline-user", rBase.get(0).getInstalledBy());
			Assert.assertNotNull(rBase.get(0).getInstalledOn());

			// baseline remaining versions with whitespace-only installed-by -> stored as NULL
			new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlBase,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true",
				"sqlmigrate.installed-by=   "
			}), null);
			vBase = dao.listVersionedMigrations(conn);
			Assert.assertEquals(4, vBase.size());
			Assert.assertNull(vBase.get(2).getInstalledBy());
			Assert.assertEquals(Migration.STATUS_BASELINED, vBase.get(2).getRunStatus());
			Assert.assertEquals(Long.valueOf(0L), vBase.get(2).getExecutionTime());
		}

		// 7. legacy 3-column SQLMIGRATE_HISTORY evolves cleanly via setup, preserving legacy rows with NULL audit columns
		String jdbcUrlLegacy = "jdbc:h2:mem:mig_audit_legacy;DB_CLOSE_DELAY=-1";
		File legacyDir = tempFolder.newFolder("mig_audit_legacy");
		File f1 = new File(legacyDir, "1.0_old.sql");
		Files.write(f1.toPath(), "create table leg1 (id integer);".getBytes(StandardCharsets.UTF_8));
		long crc1 = tbrugz.sqlmigrate.util.ChecksumUtils.getChecksumCRC32(f1);
		Files.write(legacyDir.toPath().resolve("2.0_new.sql"), "create table leg2 (id integer);".getBytes(StandardCharsets.UTF_8));

		try(Connection conn = DriverManager.getConnection(jdbcUrlLegacy)) {
			conn.createStatement().execute(
				"create table SQLMIGRATE_HISTORY (" +
				"script VARCHAR(1000) not null, " +
				"version VARCHAR(100), " +
				"crc32 NUMERIC(10), " +
				"constraint sqlm_pk primary key (script), " +
				"constraint sqlm_version_uk unique (version))");
			conn.createStatement().executeUpdate(
				"insert into SQLMIGRATE_HISTORY (script, version, crc32) values ('1.0_old.sql', '1.0', " + crc1 + ")");

			Assert.assertTrue(tbrugz.sqlmigrate.util.SchemaUtils.diffModel(conn, null, SqlMigrate.DEFAULT_MIGRATION_TABLE).getDiffListSize() > 0);

			Properties legacyProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlLegacy,
				"sqlmigrate.migrations-dir=" + legacyDir.getAbsolutePath(),
				"sqlmigrate.installed-by=upgrade-user"
			});
			new SqlMigrate().doMain(setupAndMigrateArgs, legacyProp, null);
			Assert.assertEquals(0, tbrugz.sqlmigrate.util.SchemaUtils.diffModel(conn, null, SqlMigrate.DEFAULT_MIGRATION_TABLE).getDiffListSize());
			new SqlMigrate().doMain(validateArgs, legacyProp, null);

			List<Migration> migs = dao.listVersionedMigrations(conn);
			Assert.assertEquals(2, migs.size());
			// legacy row preserved with NULL audit columns
			Migration legM1 = migs.get(0);
			Assert.assertEquals("1.0_old.sql", legM1.getScript());
			Assert.assertNull(legM1.getInstalledOn());
			Assert.assertNull(legM1.getInstalledBy());
			Assert.assertNull(legM1.getExecutionTime());
			Assert.assertNull(legM1.getRunStatus());
			// new row has audit metadata populated
			Migration legM2 = migs.get(1);
			Assert.assertEquals("2.0_new.sql", legM2.getScript());
			Assert.assertNotNull(legM2.getInstalledOn());
			Assert.assertEquals("upgrade-user", legM2.getInstalledBy());
			Assert.assertTrue(legM2.getExecutionTime() >= 0L);
			Assert.assertEquals(Migration.STATUS_EXECUTED, legM2.getRunStatus());
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testUndoMigrations() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_undo_basic;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_undo_basic");
		Files.write(migDir.toPath().resolve("1.0_t1.sql"), "create table ut1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("1.0_t1.down.sql"), "drop table if exists ut1;".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2.0_t2.sql"), "create table ut2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2.0_t2.down.sql"), "drop table if exists ut2;".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_t3.sql"), "create table ut3 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_t3.down.sql"), "drop table if exists ut3;".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("4.0_t4.sql"), "create table ut4 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("4.0_t4.down.sql"), "drop table if exists ut4;".getBytes(StandardCharsets.UTF_8));

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true"
		});
		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		new SqlMigrate().doMain(statusArgs, baseProp, null);
		new SqlMigrate().doMain(validateArgs, baseProp, null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(6, TestUtil.get1stValue(conn, sqlCountTables)); // HISTORY + LOCK + UT1..UT4

			// 1. dry-run undo does not change DB or lock table
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.dry-run=true"
			}), null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(6, TestUtil.get1stValue(conn, sqlCountTables));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_LOCK"));

			// 2. default undo reverts ONLY the 1 latest applied migration (4.0)
			new SqlMigrate().doMain(undoArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(5, TestUtil.get1stValue(conn, sqlCountTables));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version = '4.0'"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_LOCK"));
			new SqlMigrate().doMain(validateArgs, baseProp, null);

			// re-migrate re-applies 4.0 cleanly
			new SqlMigrate().doMain(migrateArgs, baseProp, null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(6, TestUtil.get1stValue(conn, sqlCountTables));

			// 3. undo with target-version=2.0 reverts 4.0 and 3.0 in descending order, leaves 1.0 and 2.0
			Properties targetProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.target-version=2.0"
			});
			new SqlMigrate().doMain(undoArgs, targetProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables)); // HISTORY + LOCK + UT1 + UT2
			// running again with target-version=2.0 is a no-op
			new SqlMigrate().doMain(undoArgs, targetProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// 4. re-apply 3.0 & 4.0; undo with max-migrations=0 is a no-op; max-migrations=2 reverts 4.0 & 3.0
			new SqlMigrate().doMain(migrateArgs, baseProp, null);
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.max-migrations=0"
			}), null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.max-migrations=2"
			}), null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(4, TestUtil.get1stValue(conn, sqlCountTables));

			// 5. both target-version and max-migrations set: stops at whichever is reached first
			new SqlMigrate().doMain(migrateArgs, baseProp, null); // back to 4
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.target-version=1.0",
				"sqlmigrate.max-migrations=1"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// 6. undoing a baselined migration logs warning and removes history row
			new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true"
			}), null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			new SqlMigrate().doMain(undoArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testUndoGuardsOrphanDownScriptsAndErrors() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_undo_guards;DB_CLOSE_DELAY=-1";
		File migDir = tempFolder.newFolder("mig_undo_guards");
		Files.write(migDir.toPath().resolve("1.0_g1.sql"), "create table ug1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("2.0_g2.sql"), "create table ug2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_g3.sql"), "create table ug3 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(migDir.toPath().resolve("3.0_g3.down.sql"), "drop table ug3;".getBytes(StandardCharsets.UTF_8));

		// 1. undo when history table does not exist: throws with failonerror=true, returns with failonerror=false
		try {
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath()
			}), null);
			Assert.fail("Expected IllegalStateException when history table is missing");
		}
		catch(IllegalStateException expected) {
			// expected
		}
		new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.failonerror=false"
		}), null);

		// 2. baseline properties rejected in undo
		try {
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.baseline=true"
			}), null);
			Assert.fail("Expected IllegalArgumentException for baseline prop in undo");
		}
		catch(IllegalArgumentException expected) {
			// expected
		}

		// setup & migrate 1.0, 2.0, 3.0 with lock table
		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
			"sqlmigrate.use-lock=true"
		});
		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			// 3. missing undo script pre-flight check: target-version=1.0 needs 3.0 and 2.0 down scripts; 2.0 is missing -> aborts BEFORE undoing 3.0
			try {
				new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
					"sqlmigrate.target-version=1.0"
				}), null);
				Assert.fail("Expected IllegalStateException on missing undo script for 2.0");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			// 3.0 was NOT undone
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.target-version=1.0",
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));

			// 4. orphan down-script (no corresponding up-script): fails in validate and undo, warns in status
			File orphanDown = new File(migDir, "9.0_orphan.down.sql");
			Files.write(orphanDown.toPath(), "drop table ug9;".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on orphan down script in validate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			try {
				new SqlMigrate().doMain(undoArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on orphan down script in undo");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			new SqlMigrate().doMain(statusArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertTrue(orphanDown.delete());

			// 5. duplicate undo versions: fails in validate and undo, warns in status
			File dupDown = new File(migDir, "3.0_dup.down.sql");
			Files.write(dupDown.toPath(), "drop table ug3;".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(validateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on duplicate undo version in validate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			try {
				new SqlMigrate().doMain(undoArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on duplicate undo version in undo");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			new SqlMigrate().doMain(statusArgs, baseProp, null);
			Assert.assertTrue(dupDown.delete());

			// 6. SQL error in undo script rolls back and preserves history row (and releases lock)
			Files.write(migDir.toPath().resolve("3.0_g3.down.sql"), "not valid undo sql;".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(undoArgs, baseProp, null);
				Assert.fail("Expected RuntimeException on invalid undo SQL");
			}
			catch(RuntimeException expected) {
				// expected
			}
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_LOCK"));
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Files.write(migDir.toPath().resolve("3.0_g3.down.sql"), "drop table ug3;".getBytes(StandardCharsets.UTF_8));

			// 7. lock contention during undo with use-lock=true
			conn.setAutoCommit(false);
			MigrationLockDao lockDao = new MigrationLockDao(null, SqlMigrate.DEFAULT_LOCK_TABLE);
			Assert.assertTrue(lockDao.acquire(conn, "blocker"));
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + migDir.getAbsolutePath(),
				"sqlmigrate.use-lock=true",
				"sqlmigrate.failonerror=false"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY"));
			Assert.assertTrue(lockDao.release(conn, "blocker"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testMultipleDirsAndRecursive() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_multi_dirs;DB_CLOSE_DELAY=-1";
		File dir1 = tempFolder.newFolder("md_v1");
		File dir2 = tempFolder.newFolder("md_v2");
		File repDir1 = tempFolder.newFolder("md_r1");
		File repDir2 = tempFolder.newFolder("md_r2");

		// versioned migrations interleaved across dir1 (1.0, 3.0) and dir2 (2.0)
		Files.write(dir1.toPath().resolve("1.0_t1.sql"), "create table mdt1 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(dir1.toPath().resolve("1.0_t1.down.sql"), "drop table mdt1;".getBytes(StandardCharsets.UTF_8));
		Files.write(dir2.toPath().resolve("2.0_t2.sql"), "create table mdt2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(dir2.toPath().resolve("2.0_t2.down.sql"), "drop table mdt2;".getBytes(StandardCharsets.UTF_8));
		Files.write(dir1.toPath().resolve("3.0_t3.sql"), "create table mdt3 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(dir1.toPath().resolve("3.0_t3.down.sql"), "drop table mdt3;".getBytes(StandardCharsets.UTF_8));

		// repeatable migrations split across repDir1 and repDir2
		Files.write(repDir1.toPath().resolve("r1.sql"), "create or replace view mdv1 as select 1 as c;".getBytes(StandardCharsets.UTF_8));
		Files.write(repDir2.toPath().resolve("r2.sql"), "create or replace view mdv2 as select 2 as c;".getBytes(StandardCharsets.UTF_8));

		String multiMigDirs = dir1.getAbsolutePath() + ", " + dir2.getAbsolutePath();
		String multiRepDirs = repDir1.getAbsolutePath() + ", " + repDir2.getAbsolutePath();

		Properties baseProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrl,
			"sqlmigrate.migrations-dir=" + multiMigDirs,
			"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs
		});

		new SqlMigrate().doMain(setupAndMigrateArgs, baseProp, null);
		new SqlMigrate().doMain(statusArgs, baseProp, null);
		new SqlMigrate().doMain(validateArgs, baseProp, null);

		try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
			Assert.assertEquals(6, TestUtil.get1stValue(conn, sqlCountTables)); // HISTORY + MDT1..3 + MDV1..2

			// undo across multiple dirs (reverts 3.0 from dir1 and 2.0 from dir2)
			new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + multiMigDirs,
				"sqlmigrate.target-version=1.0"
			}), null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// re-migrate restores 2.0 & 3.0
			new SqlMigrate().doMain(migrateArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// 2. opt-in recursive scanning
			File nestedV = new File(dir1, "release2");
			File hiddenV = new File(dir1, ".hidden");
			File skippedV = new File(dir1, "_draft");
			File nestedR = new File(repDir1, "views");
			Assert.assertTrue(nestedV.mkdir() && hiddenV.mkdir() && skippedV.mkdir() && nestedR.mkdir());

			Files.write(nestedV.toPath().resolve("4.0_t4.sql"), "create table mdt4 (id integer);".getBytes(StandardCharsets.UTF_8));
			Files.write(nestedV.toPath().resolve("4.0_t4.down.sql"), "drop table mdt4;".getBytes(StandardCharsets.UTF_8));
			Files.write(hiddenV.toPath().resolve("9.0_hid.sql"), "create table mdhid (id integer);".getBytes(StandardCharsets.UTF_8));
			Files.write(skippedV.toPath().resolve("8.0_skip.sql"), "create table mdskip (id integer);".getBytes(StandardCharsets.UTF_8));
			Files.write(nestedR.toPath().resolve("r3.sql"), "create or replace view mdv3 as select 3 as c;".getBytes(StandardCharsets.UTF_8));

			// default (recursive=false): nested files ignored
			new SqlMigrate().doMain(migrateArgs, baseProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// repeatable-migrations-dir.recursive=true only: picks up r3.sql, still skips 4.0_t4.sql
			new SqlMigrate().doMain(migrateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + multiMigDirs,
				"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs,
				"sqlmigrate.repeatable-migrations-dir.recursive=true"
			}), null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));

			// migrations-dir.recursive=true (inherited by repeatables): picks up 4.0_t4.sql, still skips .hidden and _draft
			Properties recProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + multiMigDirs,
				"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs,
				"sqlmigrate.migrations-dir.recursive=true"
			});
			new SqlMigrate().doMain(migrateArgs, recProp, null);
			Assert.assertEquals(4, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
			new SqlMigrate().doMain(validateArgs, recProp, null);
			new SqlMigrate().doMain(statusArgs, recProp, null);

			// undo works with nested down-script
			new SqlMigrate().doMain(undoArgs, recProp, null);
			Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// 3. duplicate version across dir1 and dir2 fails
			File dupVer = new File(dir1, "2.0_dup.sql");
			Files.write(dupVer.toPath(), "create table mdd (id integer);".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(migrateArgs, baseProp, null);
				Assert.fail("Expected IllegalStateException on cross-directory duplicate version");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Assert.assertTrue(dupVer.delete());

			// 4. duplicate repeatable script across repDir1 and repDir2 fails in validate, migrate, repair, baseline-repeatables; warns in status
			File dupRep = new File(repDir2, "r1.sql");
			Files.write(dupRep.toPath(), "create or replace view mdv1 as select 99 as c;".getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(validateArgs, recProp, null);
				Assert.fail("Expected IllegalStateException on duplicate repeatable script in validate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			try {
				new SqlMigrate().doMain(migrateArgs, recProp, null);
				Assert.fail("Expected IllegalStateException on duplicate repeatable script in migrate");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			try {
				new SqlMigrate().doMain(repairArgs, recProp, null);
				Assert.fail("Expected IllegalStateException on duplicate repeatable script in repair");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			try {
				new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=" + multiMigDirs,
					"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs,
					"sqlmigrate.baseline-repeatables=all"
				}), null);
				Assert.fail("Expected IllegalStateException on duplicate repeatable script in baseline-repeatables");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			// failonerror=false returns cleanly, status warns and succeeds
			Properties recNoFail = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + multiMigDirs,
				"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs,
				"sqlmigrate.migrations-dir.recursive=true",
				"sqlmigrate.failonerror=false"
			});
			new SqlMigrate().doMain(migrateArgs, recNoFail, null);
			new SqlMigrate().doMain(repairArgs, recNoFail, null);
			new SqlMigrate().doMain(setupArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=" + multiMigDirs,
				"sqlmigrate.repeatable-migrations-dir=" + multiRepDirs,
				"sqlmigrate.baseline-repeatables=all",
				"sqlmigrate.failonerror=false"
			}), null);
			new SqlMigrate().doMain(statusArgs, recProp, null);
			Assert.assertTrue(dupRep.delete());
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testClasspathMigrationsAndMixedLocations() throws Exception {
		String jdbcUrl = "jdbc:h2:mem:mig_cp_test;DB_CLOSE_DELAY=-1";

		// build a temporary JAR with versioned (flat + nested), down scripts, repeatables, and an unsupported .properties script
		File jarFile = tempFolder.newFile("sqlmigrate_cp_test.jar");
		try(JarOutputStream jos = new JarOutputStream(new FileOutputStream(jarFile))) {
			MigrationIOTest.addJarEntry(jos, "cp_migs/", null);
			MigrationIOTest.addJarEntry(jos, "cp_migs/1.0_jar1.sql", "create table cpj1 (id integer);");
			MigrationIOTest.addJarEntry(jos, "cp_migs/1.0_jar1.down.sql", "drop table cpj1;");
			MigrationIOTest.addJarEntry(jos, "cp_migs/sub/", null);
			MigrationIOTest.addJarEntry(jos, "cp_migs/sub/3.0_jar3.sql", "create table cpj3 (id integer);");
			MigrationIOTest.addJarEntry(jos, "cp_migs/sub/3.0_jar3.down.sql", "drop table cpj3;");
			MigrationIOTest.addJarEntry(jos, "cp_rep/", null);
			MigrationIOTest.addJarEntry(jos, "cp_rep/r_jar.sql", "create or replace view cpjv1 as select 1 as c;");
			MigrationIOTest.addJarEntry(jos, "cp_bad_props/", null);
			MigrationIOTest.addJarEntry(jos, "cp_bad_props/1.0_imp.properties", "import=csv\n");
		}

		// build a filesystem directory with version 2.0 (interleaved between JAR 1.0 and JAR 3.0)
		File fsDir = tempFolder.newFolder("cp_fs_dir");
		Files.write(fsDir.toPath().resolve("2.0_fs2.sql"), "create table cpfs2 (id integer);".getBytes(StandardCharsets.UTF_8));
		Files.write(fsDir.toPath().resolve("2.0_fs2.down.sql"), "drop table cpfs2;".getBytes(StandardCharsets.UTF_8));

		ClassLoader prevCl = Thread.currentThread().getContextClassLoader();
		try(URLClassLoader cl = new URLClassLoader(new URL[] { jarFile.toURI().toURL() }, prevCl)) {
			Thread.currentThread().setContextClassLoader(cl);

			Properties mixedProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrl,
				"sqlmigrate.migrations-dir=classpath:cp_migs, filesystem:" + fsDir.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=classpath:cp_rep",
				"sqlmigrate.migrations-dir.recursive=true"
			});

			new SqlMigrate().doMain(setupAndMigrateArgs, mixedProp, null);
			new SqlMigrate().doMain(statusArgs, mixedProp, null);
			new SqlMigrate().doMain(validateArgs, mixedProp, null);

			try(Connection conn = DriverManager.getConnection(jdbcUrl)) {
				Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
				Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is null"));
				Assert.assertEquals(5, TestUtil.get1stValue(conn, sqlCountTables)); // HISTORY + CPJ1 + CPFS2 + CPJ3 + CPJV1

				// undo reverts 3.0 (from nested JAR) and 2.0 (from filesystem), leaving 1.0
				new SqlMigrate().doMain(undoArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=classpath:cp_migs, filesystem:" + fsDir.getAbsolutePath(),
					"sqlmigrate.migrations-dir.recursive=true",
					"sqlmigrate.target-version=1.0"
				}), null);
				Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
				Assert.assertEquals(3, TestUtil.get1stValue(conn, sqlCountTables)); // HISTORY + CPJ1 + CPJV1

				// re-migrate restores 2.0 & 3.0 cleanly
				new SqlMigrate().doMain(migrateArgs, mixedProp, null);
				Assert.assertEquals(3, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
				new SqlMigrate().doMain(validateArgs, mixedProp, null);
			}

			// .properties importer inside JAR throws UnsupportedOperationException
			String jdbcUrlProps = "jdbc:h2:mem:mig_cp_props;DB_CLOSE_DELAY=-1";
			try {
				new SqlMigrate().doMain(setupAndMigrateArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrlProps,
					"sqlmigrate.migrations-dir=classpath:cp_bad_props"
				}), null);
				Assert.fail("Expected UnsupportedOperationException for .properties inside JAR");
			}
			catch(UnsupportedOperationException expected) {
				// expected
			}

			// missing classpath location fails fast with IllegalArgumentException
			try {
				new SqlMigrate().doMain(statusArgs, TestUtil.createProperties(new String[] {
					"sqlmigrate.dburl=" + jdbcUrl,
					"sqlmigrate.migrations-dir=classpath:does/not/exist"
				}), null);
				Assert.fail("Expected IllegalArgumentException for missing classpath location");
			}
			catch(IllegalArgumentException expected) {
				// expected
			}
		}
		finally {
			Thread.currentThread().setContextClassLoader(prevCl);
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void testSqlPlaceholderSubstitution() throws Exception {
		// unit checks for findUnresolvedPlaceholders
		Assert.assertTrue(SqlMigrate.findUnresolvedPlaceholders(null).isEmpty());
		Assert.assertTrue(SqlMigrate.findUnresolvedPlaceholders("select 1").isEmpty());
		Assert.assertEquals(Arrays.asList("a", "b"), SqlMigrate.findUnresolvedPlaceholders("select '${a}', '${b}'"));

		// 1. default (replace-placeholders=false): literal ${env} is preserved untouched
		String jdbcUrlOff = "jdbc:h2:mem:mig_ph_off;DB_CLOSE_DELAY=-1";
		File dirOff = tempFolder.newFolder("mig_ph_off");
		Files.write(dirOff.toPath().resolve("1.0_lit.sql"),
			"create table ph_lit (v varchar(50)); insert into ph_lit values ('${env}');".getBytes(StandardCharsets.UTF_8));
		new SqlMigrate().doMain(setupAndMigrateArgs, TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlOff,
			"sqlmigrate.migrations-dir=" + dirOff.getAbsolutePath(),
			"env=prod"
		}), null);
		try(Connection conn = DriverManager.getConnection(jdbcUrlOff)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from ph_lit where v = '${env}'"));
		}

		// 2. replace-placeholders=true: direct papp properties (versioned, repeatable, undo, fallback chain, sqlmigrate.* props, raw-file checksum validation)
		String jdbcUrlOn = "jdbc:h2:mem:mig_ph_on;DB_CLOSE_DELAY=-1";
		File dirOn = tempFolder.newFolder("mig_ph_on");
		File repOn = tempFolder.newFolder("mig_ph_rep");
		Files.write(dirOn.toPath().resolve("1.0_cfg.sql"), (
			"create schema if not exists ${schema};\n" +
			"create table ${schema}.cfg (id integer, env_val varchar(50), fb_val varchar(50), tbl_val varchar(50));\n" +
			"insert into ${schema}.cfg values (1, '${env}', '${unset_key|fallback_key}', '${sqlmigrate.migration-table}');\n"
		).getBytes(StandardCharsets.UTF_8));
		Files.write(dirOn.toPath().resolve("1.0_cfg.down.sql"),
			"drop table ${schema}.cfg;".getBytes(StandardCharsets.UTF_8));
		Files.write(repOn.toPath().resolve("r_cfg.sql"),
			"create or replace view ${schema}.v_cfg as select '${env}' as env_name;".getBytes(StandardCharsets.UTF_8));

		Properties onProp = TestUtil.createProperties(new String[] {
			"sqlmigrate.dburl=" + jdbcUrlOn,
			"sqlmigrate.migrations-dir=" + dirOn.getAbsolutePath(),
			"sqlmigrate.repeatable-migrations-dir=" + repOn.getAbsolutePath(),
			"sqlmigrate.migration-table=SQLMIGRATE_HISTORY",
			"sqlmigrate.replace-placeholders=true",
			"schema=MYAPP",
			"env=prod",
			"fallback_key=fb_ok"
		});
		new SqlMigrate().doMain(setupAndMigrateArgs, onProp, null);
		new SqlMigrate().doMain(validateArgs, onProp, null);

		try(Connection conn = DriverManager.getConnection(jdbcUrlOn)) {
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from MYAPP.cfg where env_val = 'prod' and fb_val = 'fb_ok' and tbl_val = 'SQLMIGRATE_HISTORY'"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn,
				"select count(*) from MYAPP.v_cfg where env_name = 'prod'"));

			// validate still passes even with different property values (checksum is on raw script)
			new SqlMigrate().doMain(validateArgs, TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlOn,
				"sqlmigrate.migrations-dir=" + dirOn.getAbsolutePath(),
				"sqlmigrate.repeatable-migrations-dir=" + repOn.getAbsolutePath(),
				"sqlmigrate.replace-placeholders=true",
				"schema=OTHER",
				"env=staging"
			}), null);

			// undo substitutes placeholders in .down.sql
			new SqlMigrate().doMain(undoArgs, onProp, null);
			Assert.assertEquals(0, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(0, TestUtil.get1stValue(conn,
				"select count(*) from INFORMATION_SCHEMA.TABLES where TABLE_SCHEMA = 'MYAPP' and TABLE_NAME = 'CFG'"));

			// re-apply 1.0
			new SqlMigrate().doMain(migrateArgs, onProp, null);
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// 3. unresolved placeholder: fails by default (and rolls back)
			Files.write(dirOn.toPath().resolve("2.0_unres.sql"), (
				"create table ph_unres (v varchar(50));\n" +
				"insert into ph_unres values ('${undefined_var}');\n"
			).getBytes(StandardCharsets.UTF_8));
			try {
				new SqlMigrate().doMain(migrateArgs, onProp, null);
				Assert.fail("Expected IllegalStateException on unresolved placeholder");
			}
			catch(IllegalStateException expected) {
				// expected
			}
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));

			// 4. fail-on-unresolved=false warns and executes with literal placeholder preserved
			// (use fresh script name since H2 DDL auto-commits table creation in previous test)
			Files.write(dirOn.toPath().resolve("2.0_unres.sql"), (
				"create table if not exists ph_unres (v varchar(50));\n" +
				"insert into ph_unres values ('${undefined_var}');\n"
			).getBytes(StandardCharsets.UTF_8));
			Properties allowUnresProp = TestUtil.createProperties(new String[] {
				"sqlmigrate.dburl=" + jdbcUrlOn,
				"sqlmigrate.migrations-dir=" + dirOn.getAbsolutePath(),
				"sqlmigrate.replace-placeholders=true",
				"sqlmigrate.replace-placeholders.fail-on-unresolved=false",
				"schema=MYAPP",
				"env=prod"
			});
			new SqlMigrate().doMain(migrateArgs, allowUnresProp, null);
			Assert.assertEquals(2, TestUtil.get1stValue(conn, "select count(*) from SQLMIGRATE_HISTORY where version is not null"));
			Assert.assertEquals(1, TestUtil.get1stValue(conn, "select count(*) from ph_unres where v = '${undefined_var}'"));
		}
	}
}
