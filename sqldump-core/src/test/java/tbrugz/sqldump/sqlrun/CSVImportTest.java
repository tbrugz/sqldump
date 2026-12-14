package tbrugz.sqldump.sqlrun;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.URL; 
import java.net.URLClassLoader;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.junit.Assert;
import org.junit.Test;

import tbrugz.sqldump.def.ProcessingException;
import tbrugz.sqldump.sqlrun.def.Constants;
import tbrugz.sqldump.sqlrun.def.Importer;
import tbrugz.sqldump.sqlrun.importers.CSVImporter;
import tbrugz.sqldump.sqlrun.importers.ImporterHelper;
import tbrugz.sqldump.util.ConnectionUtil;
import tbrugz.sqldump.util.ParametrizedProperties;

public class CSVImportTest {
	
	/*public static final String H2_JAR_PATH = "lib/h2-1.3.168.jar";
	
	@Test @Ignore
	public void doImportWithNewClassLoader() throws Exception {
		String userdir = System.getProperty("user.dir");
		//ClassLoader loader = loadJar(new URL("file://D:/proj/sqldump/"+H2_JAR_PATH));
		String url = "file://"+userdir+"/"+H2_JAR_PATH;
		System.out.println("user.dir: "+userdir+" ; url: "+url);
		ClassLoader loader = loadJar(new URL(url));
		Class<?> clazz = Class.forName("org.h2.Driver", true, loader);
		
		String[] params = {"-propfile=test/sqlrun-h2-csv.properties"};
		SQLRun.main(params);
	}*/

	@Test
	public void doImport() throws Exception {
		String[] params = {"-propfile=src/test/resources/sqlrun-h2-csv.properties"};
		SQLRun.main(params);
	}

	@Test(expected = ProcessingException.class)
	public void doImportWithError() throws Exception {
		String propsStr = 
			"@includes=src/test/resources/sqlrun-h2-csv.properties\n"+
			"sqlrun.exec.00.statement=drop table unexistent";
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
	}

	@Test
	public void doImportWithLimit() throws Exception {
		String propsStr = 
			"@includes=src/test/resources/sqlrun-h2-csv.properties\n"+
			"sqlrun.exec.20.limit=10";
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
		
		Connection conn = ConnectionUtil.initDBConnection("sqlrun", p);
		Assert.assertEquals(10, get1stValue(conn, "select count(*) from ins_csv"));
	}
	
	static ClassLoader loadJar(URL url) {
		ClassLoader loader = URLClassLoader.newInstance(
			new URL[] { url },
			CSVImportTest.class.getClassLoader()
		);
		return loader;
	}
	
	static int get1stValue(Connection conn, String sql) throws SQLException {
		try (Statement stmt = conn.createStatement()) {
			ResultSet rs = stmt.executeQuery(sql);
			rs.next();
			return rs.getInt(1);
		}
	}
	
	@Test
	public void useCsvImporter() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_csv2 (ID_TSE integer, SIGLA varchar, NOME varchar, DEFERIMENTO varchar, PRESIDENTE_NACIONAL varchar, NUMERO integer)");
		stmt.execute();
		String execId = "1";
		Properties p = new Properties();
		
		p.setProperty("sqlrun.exec."+execId+".inserttable", "ins_csv2");
		p.setProperty("sqlrun.exec."+execId+".columndelimiter", ";");
		p.setProperty("sqlrun.exec."+execId+".skipnlines", "1");
		InputStream is = new FileInputStream("src/test/resources/data/tse_partidos.csv");
		
		Importer imp = new CSVImporter();
		imp.setConnection(conn);
		imp.setExecId(execId);
		imp.setProperties(p);
		imp.importStream(is);

		Assert.assertEquals(29, get1stValue(conn, "select count(*) from ins_csv2"));
		conn.close();
	}

	@Test
	public void useCsvImporterWithHelper() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_csv2 (ID_TSE integer, SIGLA varchar, NOME varchar, DEFERIMENTO varchar, PRESIDENTE_NACIONAL varchar, NUMERO integer)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv2");
		p.setProperty(CSVImporter.SUFFIX_COLUMNDELIMITER, ";");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		InputStream is = new FileInputStream("src/test/resources/data/tse_partidos.csv");
		
		Importer imp = new CSVImporter();
		ImporterHelper.setImporterPlainProperties(imp, p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(29, get1stValue(conn, "select count(*) from ins_csv2"));
		conn.close();
	}
	
	@Test
	public void useCsvImporterWithHelper2() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_csv2 (ID_TSE integer, SIGLA varchar, NOME varchar, DEFERIMENTO varchar, PRESIDENTE_NACIONAL varchar, NUMERO integer)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv2");
		p.setProperty(CSVImporter.SUFFIX_COLUMNDELIMITER, ";");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		InputStream is = new FileInputStream("src/test/resources/data/tse_partidos.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(29, get1stValue(conn, "select count(*) from ins_csv2"));
		conn.close();
	}

	@Test
	public void useCsvImporterHelperWithCreateTable() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		//PreparedStatement stmt = conn.prepareStatement("create table ins_csv (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		//stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		conn.close();
	}

	@Test
	public void useScsvImporterHelper() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_scsv (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_scsv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.scsv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("scsv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_scsv"));
		conn.close();
	}

	@Test
	public void usePsvImporterHelper() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_psv (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_psv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.psv");
		Importer imp = ImporterHelper.getImporterByFileExt("psv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_psv"));
		conn.close();
	}

	@Test
	public void useTsvImporterHelper() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_tsv (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_tsv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "2");

		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.tsv");
		Importer imp = ImporterHelper.getImporterByFileExt("tsv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(4, get1stValue(conn, "select count(*) from ins_tsv"));
		conn.close();
	}

	/*
	@Test
	public void useTsvImporterHelper2() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_tsv2 (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		stmt.execute();

		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.tsv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("tsv");
		imp.setConnection(conn);
		ImporterHelper.setPlainProperty(imp, Constants.SUFFIX_INSERTTABLE, "ins_tsv2");
		ImporterHelper.setPlainProperty(imp, Constants.SUFFIX_SKIP_N, "2");
		imp.importStream(is);

		Assert.assertEquals(4, get1stValue(conn, "select count(*) from ins_tsv2"));
		conn.close();
	}
	*/

	@Test
	public void useTsvImporterHelperWithLimit() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_tsv (id integer, name varchar, supervisor_id integer, department_id integer, salary float)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_tsv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "2");
		p.setProperty(Constants.SUFFIX_LIMIT_LINES, "2");

		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.tsv");
		Importer imp = ImporterHelper.getImporterByFileExt("tsv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(2, get1stValue(conn, "select count(*) from ins_tsv"));
		conn.close();
	}

	@Test
	public void useTsvImporterHelperColTypes() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		PreparedStatement stmt = conn.prepareStatement("create table ins_tsv (id integer, name varchar, supervisor_id integer)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_tsv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int");

		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.tsv");
		Importer imp = ImporterHelper.getImporterByFileExt("tsv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_tsv"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_tsv");
		Assert.assertEquals(3, rs.getMetaData().getColumnCount());
		conn.close();
	}

	@Test
	public void importCsvSkipCols() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, - , string");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_csv");
		Assert.assertEquals(2, rs.getMetaData().getColumnCount());

		conn.close();
	}

	@Test
	public void importWith1stLineAsColNames() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_csv");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		conn.close();
	}

	@Test
	public void importWith1stLineAsColNamesAndSkip() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,-,-,int");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_csv");
		Assert.assertEquals(3, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(3));
		conn.close();
	}
	
	@Test
	public void importWithColNamesProperty() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		// changing column names order:
		PreparedStatement stmt = conn.prepareStatement(
			"create table ins_csv (id integer, name varchar, salary integer, supervisor_id integer, dept_id integer)");
		stmt.execute();

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, CSVImportTest.get1stValue(conn, "select count(*) from ins_csv"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_csv");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(3));
		Assert.assertEquals("SUPERVISOR_ID", rs.getMetaData().getColumnName(4));
		Assert.assertEquals("DEPT_ID", rs.getMetaData().getColumnName(5));
		conn.close();
	}

	@Test
	public void importWithColNamesPropertyAndCreateTable() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, CSVImportTest.get1stValue(conn, "select count(*) from ins_csv"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_csv");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SUPERVISOR_ID", rs.getMetaData().getColumnName(3));
		Assert.assertEquals("DEPT_ID", rs.getMetaData().getColumnName(4));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(5));
		conn.close();
	}

	@Test
	public void importWithLocation() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary, blobcol");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int,text-location");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp-with-location.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(3, CSVImportTest.get1stValue(conn, "select count(blobcol) from ins_csv")); // 3 blobs imported
		conn.close();
	}

	@Test
	public void importWithLocation2() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary, blobcol");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int,text-location");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line
		p.setProperty(Constants.SUFFIX_ALLOWED_PATH_LOCATIONS, Paths.get(".").toAbsolutePath().normalize().toString()+"/src/test");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp-with-location.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(2, CSVImportTest.get1stValue(conn, "select count(blobcol) from ins_csv")); // 2 blobs imported
		conn.close();
	}
	
	@Test
	public void importWithLocationErr() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary, blobcol");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int,text-location");
		p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line
		p.setProperty(Constants.SUFFIX_ALLOWED_PATH_LOCATIONS, "/xyz");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp-with-location.csv");
		
		Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(0, CSVImportTest.get1stValue(conn, "select count(blobcol) from ins_csv")); // 0 blobs imported
		conn.close();
	}

	static final String CSV_WITH_NULLS =
		"id,name,salary\n" +
		"1,john,2000\n" +
		"2,,2000\n" +
		"3,jane,\n" +
		"4,,\n" +
		"5,wilson,1000\n";

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsByIndex() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "2");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// rows 2 and 4 have null in column 2 (name)
			Assert.assertEquals(3, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsByNameAndIndex() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "2, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// only rows 1 and 5 have both col 2 and salary non-null
			Assert.assertEquals(2, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsShortRowAndOutOfBoundsIndex() throws Exception {
		String csvShortRow =
			"id,name,salary\n" +
			"1,john,2000\n" +
			"2,mary\n" +
			"3,wilson,1000\n";

		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "3");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(csvShortRow.getBytes()));

			// row 2 has length 2 <= idx 2, so it is skipped without ArrayIndexOutOfBoundsException
			Assert.assertEquals(2, get1stValue(conn, "select count(*) from ins_csv"));
		}

		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "10");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(csvShortRow.getBytes()));

			// index beyond column count skips all rows
			Assert.assertEquals(0, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test(expected = IllegalArgumentException.class)
	public void importSkipLineOnNullColsUnknownColumnFailOnError() {
		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
		p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "nonexistent");

		ImporterHelper.getImporterByFileExt("csv", p);
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsUnknownColumnNoFailOnError() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_FAILONERROR, "false");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name, nonexistent");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// error disables skip-line-on-null-cols, so all 5 rows are imported
			Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test(expected = IllegalStateException.class)
	public void importSkipLineOnNullColsWithoutColumnNamesFailOnError() {
		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
		p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name");

		ImporterHelper.getImporterByFileExt("csv", p);
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsWithoutColumnNamesNoFailOnError() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_N, "1");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_FAILONERROR, "false");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// error disables skip-line-on-null-cols, so all 5 rows are imported
			Assert.assertEquals(5, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Tests generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsWith1stLineAsColNames() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// only rows 1 and 5 have both name and salary non-null
			Assert.assertEquals(2, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

	/** @implNote Tests generated by LLM agent */
	@Test(expected = IllegalArgumentException.class)
	public void importSkipLineOnNullColsWith1stLineAsColNamesUnknownCol() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "nonexistent");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importSkipLineOnNullColsWith1stLineAsColNamesExistingTable() throws Exception {
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			try (Statement stmt = conn.createStatement()) {
				stmt.execute("create table ins_csv (id integer, name varchar, salary integer)");
			}

			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_csv");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(CSVImporter.SUFFIX_NULL_CONSTANT, "");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("csv", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(CSV_WITH_NULLS.getBytes()));

			// header row is skipped and only rows 1 and 5 have both name and salary non-null
			Assert.assertEquals(2, get1stValue(conn, "select count(*) from ins_csv"));
		}
	}

}
