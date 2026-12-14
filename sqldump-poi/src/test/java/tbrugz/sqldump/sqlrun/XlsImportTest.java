package tbrugz.sqldump.sqlrun;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.Properties;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.Assert;
import org.junit.Test;

import tbrugz.sqldump.TestUtil4Poi;
import tbrugz.sqldump.sqlrun.def.Constants;
import tbrugz.sqldump.sqlrun.def.Importer;
import tbrugz.sqldump.sqlrun.importers.ImporterHelper;
import tbrugz.sqldump.sqlrun.importers.XlsImporter;
import tbrugz.sqldump.util.ConnectionUtil;
import tbrugz.sqldump.util.ParametrizedProperties;

public class XlsImportTest {
	
	static String DIR = "src/test/resources/";
	
	@Test
	public void doImportXls() throws Exception {
		String propsStr = 
			"@includes="+DIR+"/sqlrun-h2-xls.properties\n"+
			"sqlrun.exec.02.statement=create table ins_xls (ID integer, NAME varchar, SUPERVISOR_ID integer, DEPARTMENT_ID integer, SALARY integer)\n"+
			"";
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
		
		Connection conn = ConnectionUtil.initDBConnection("sqlrun", p);
		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
	}
	
	@Test
	public void doImportXlsx() throws Exception {
		String propsStr = 
			"@includes="+DIR+"/sqlrun-h2-xls.properties\n"+
			"sqlrun.exec.02.statement=create table ins_xls (ID integer, NAME varchar, SUPERVISOR_ID integer, DEPARTMENT_ID integer, SALARY integer)\n"+
			"sqlrun.exec.20.importfile=${basedir}/src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx\n";
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
		
		Connection conn = ConnectionUtil.initDBConnection("sqlrun", p);
		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
	}

	@Test
	public void doImportXlsWithCreateTable() throws Exception {
		String propsStr = 
			"@includes="+DIR+"/sqlrun-h2-xls.properties\n"+
			"sqlrun.exec.20.do-create-table=true\n"+
			"";
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
		
		Connection conn = ConnectionUtil.initDBConnection("sqlrun", p);
		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
	}

	@Test
	public void doImportXlsxColMapper() throws Exception {
		String propsStr = 
			"@includes="+DIR+"/sqlrun-h2-xls.properties\n"+
			"sqlrun.exec.02.statement=create table ins_xls (ID integer, NAME varchar, DBLSALARY integer)\n"+
			"sqlrun.exec.20.importfile=${basedir}/src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx\n"+
			"sqlrun.exec.20.insertsql=insert into ins_xls (id, name, dblsalary) values (${0}, ${1}, ${4}+${4})\n"
			;
		InputStream sis = new ByteArrayInputStream(propsStr.getBytes());

		Properties p = new ParametrizedProperties();
		p.load(sis);
		SQLRun sqlr = new SQLRun();
		sqlr.doMain(null, p);
		
		Connection conn = ConnectionUtil.initDBConnection("sqlrun", p);
		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
	}

	@Test
	public void useXlsImporter() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		String execId = "1";
		Properties p = new Properties();
		
		p.setProperty("sqlrun.exec."+execId+".inserttable", "ins_xls2");
		p.setProperty("sqlrun.exec."+execId+".do-create-table", "true");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = new XlsImporter();
		imp.setConnection(conn);
		imp.setExecId(execId);
		imp.setProperties(p);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls2"));
		conn.close();
	}

	@Test
	public void useXlsImporterWithHelper() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls2");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = new XlsImporter();
		ImporterHelper.setImporterPlainProperties(imp, p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls2"));
		conn.close();
	}

	@Test
	public void useXlsImporterWithHelper2() throws Exception {
		// setup
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");
		
		// read xlsx
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls2");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
		imp.setConnection(conn);
		imp.importStream(is);
		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls2"));

		// read xls
		is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xls");
		p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls2");
		imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);
		Assert.assertEquals(10, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls2"));
		
		// close
		conn.close();
	}

	@Test
	public void useXlsImporterWithHelperAndLimit() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls2");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_LIMIT_LINES, "3");
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(3, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls2"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls2");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		conn.close();
	}

	@Test
	public void useXlsImporterColTypes() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls");
		Assert.assertEquals(3, rs.getMetaData().getColumnCount());
		conn.close();
	}

	@Test
	public void importWith1stLineAsColNames() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(5));
		conn.close();
	}

	@Test
	public void importWith1stLineAsColNamesAndSkip() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,-,-,int");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls");
		Assert.assertEquals(3, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(3));
		conn.close();
	}
	
	@Test
	public void importSkipCol() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "-,string,-,-,int");
		
		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls");
		Assert.assertEquals(2, rs.getMetaData().getColumnCount());
		conn.close();
	}

	@Test
	public void importWithColNamesProperty() throws Exception {
		Connection conn = DriverManager.getConnection("jdbc:h2:mem:");

		Properties p = new Properties();
		p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
		p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
		p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, supervisor_id, dept_id, salary");
		p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int,string,int,int,int");
		//p.setProperty(Constants.SUFFIX_SKIP_N, "1"); // skips header line

		InputStream is = new FileInputStream("src/test/resources/tbrugz/sqldump/sqlrun/emp.xlsx");
		
		Importer imp = ImporterHelper.getImporterByFileExt("xls", p);
		imp.setConnection(conn);
		imp.importStream(is);

		Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		ResultSet rs = conn.createStatement().executeQuery("select * from ins_xls");
		Assert.assertEquals(5, rs.getMetaData().getColumnCount());
		Assert.assertEquals("ID", rs.getMetaData().getColumnName(1));
		Assert.assertEquals("NAME", rs.getMetaData().getColumnName(2));
		Assert.assertEquals("SUPERVISOR_ID", rs.getMetaData().getColumnName(3));
		Assert.assertEquals("DEPT_ID", rs.getMetaData().getColumnName(4));
		Assert.assertEquals("SALARY", rs.getMetaData().getColumnName(5));
		conn.close();
	}

	static byte[] createXlsxWithNulls() throws Exception {
		try (XSSFWorkbook wb = new XSSFWorkbook();
				ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
			Sheet sheet = wb.createSheet("emp");

			Row r0 = sheet.createRow(0);
			r0.createCell(0).setCellValue("id");
			r0.createCell(1).setCellValue("name");
			r0.createCell(2).setCellValue("salary");

			Row r1 = sheet.createRow(1);
			r1.createCell(0).setCellValue(1);
			r1.createCell(1).setCellValue("john");
			r1.createCell(2).setCellValue(2000);

			Row r2 = sheet.createRow(2); // missing cell at col 1 (name)
			r2.createCell(0).setCellValue(2);
			r2.createCell(2).setCellValue(2000);

			Row r3 = sheet.createRow(3); // blank cell at col 2 (salary)
			r3.createCell(0).setCellValue(3);
			r3.createCell(1).setCellValue("jane");
			r3.createCell(2).setBlank();

			Row r4 = sheet.createRow(4); // shorter row (only 2 cells)
			r4.createCell(0).setCellValue(4);
			r4.createCell(1).setCellValue("lucas");

			Row r5 = sheet.createRow(5);
			r5.createCell(0).setCellValue(5);
			r5.createCell(1).setCellValue("wilson");
			r5.createCell(2).setCellValue(1000);

			wb.write(baos);
			return baos.toByteArray();
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsByIndex() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "2");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));

			// row 2 skipped (null name); rows 1, 3, 4, 5 imported
			Assert.assertEquals(4, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsByNameAndIndex() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_NAMES, "id, name, salary");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "2, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));

			// rows 2 (missing name), 3 (blank salary), 4 (short row) skipped -> only rows 1 and 5 imported
			Assert.assertEquals(2, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsOutOfBoundsIndex() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "10");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));

			Assert.assertEquals(0, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

	/** @implNote Tests generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsWith1stLineAsColNames() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));

			// rows 2 (missing name), 3 (blank salary), 4 (short row) skipped -> only rows 1 and 5 imported
			Assert.assertEquals(2, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsNoHeaderWith1stLineAsColNames() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_DO_CREATE_TABLE, "true");
			p.setProperty("1st-line-is-header", "false");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "string, string, string");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "2");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));

			// 6 rows total (header treated as data), row 2 has null in col 2 -> 5 rows imported
			Assert.assertEquals(5, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

	/** @implNote Test generated by LLM agent */
	@Test
	public void importXlsSkipLineOnNullColsMultipleStreamsWith1stLineAsColNames() throws Exception {
		byte[] xlsx = createXlsxWithNulls();
		try (Connection conn = DriverManager.getConnection("jdbc:h2:mem:")) {
			conn.createStatement().execute("create table ins_xls (id integer, name varchar, salary integer)");

			Properties p = new Properties();
			p.setProperty(Constants.SUFFIX_INSERTTABLE, "ins_xls");
			p.setProperty(Constants.SUFFIX_1ST_LINE_AS_COLUMN_NAMES, "true");
			p.setProperty(Constants.SUFFIX_COLUMN_TYPES, "int, string, int");
			p.setProperty(Constants.SUFFIX_SKIP_ON_NULL_COLS, "name, salary");

			Importer imp = ImporterHelper.getImporterByFileExt("xlsx", p);
			imp.setConnection(conn);
			imp.importStream(new ByteArrayInputStream(xlsx));
			imp.importStream(new ByteArrayInputStream(xlsx));

			// 2 valid rows per stream -> 4 rows total, without re-initialization error
			Assert.assertEquals(4, TestUtil4Poi.get1stValue(conn, "select count(*) from ins_xls"));
		}
	}

}
