package tbrugz.sqldump.resultset;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

public class ResultSetArrayAdapter extends AbstractNavigationalResultSet {
	
	private static final Log log = LogFactory.getLog(ResultSetArrayAdapter.class);

	static final String INDEX_COLNAME = "index";
	
	public static class ResultSetArrayMetaData extends AbstractResultSetMetaData {
		final boolean withIndexColumn;
		final List<String> colNames = new ArrayList<String>();
		final List<Integer> colTypes = new ArrayList<Integer>();
	
		public ResultSetArrayMetaData(boolean withIndexColumn, String columnName, Class<?> columnType) {
			this.withIndexColumn = withIndexColumn;
			if(withIndexColumn) {
				colNames.add(INDEX_COLNAME);
				colTypes.add(Types.INTEGER);
			}
			colNames.add(columnName);
			colTypes.add(getType(columnType));
		}

		int getType(Class<?> type) {
			if(type == Boolean.TYPE) { return Types.BOOLEAN; }
			if(type == Boolean.class) { return Types.BOOLEAN; }
			//XXX add more types?
			//XXX JAVA_OBJECT? STRING?
			return Types.JAVA_OBJECT;
		}
		
		@Override
		public int getColumnCount() throws SQLException {
			return withIndexColumn?2:1;
		}
		
		@Override
		public String getColumnLabel(int column) throws SQLException {
			return colNames.get(column-1);
		}
		
		@Override
		public String getColumnName(int column) throws SQLException {
			return colNames.get(column-1);
		}
		
		@Override
		public int getColumnType(int column) throws SQLException {
			return colTypes.get(column-1);
		}
		
	}
	
	final Object[] arr;
	final Class<?> arrType;
	final boolean withIndexColumn;
	final String columnName;
	
	int position = -1;
	
	public ResultSetArrayAdapter(Object[] arr, boolean withIndexColumn, String columnName) {
		this.arr = arr;
		this.withIndexColumn = withIndexColumn;
		this.columnName = columnName;
		this.arrType = getArrayType(arr);
		//log.info("ResultSetArrayAdapter:: arr["+arrType.getSimpleName()+"]: "+Arrays.asList(arr));
	}
	
	static Class<?> getArrayType(Object[] arr) {
		if(arr.length>0) {
			if(arr[0]==null) {
				//log.warn("ResultSetArrayAdapter:: arr[0]==null");
				return arr.getClass().getComponentType();
			}
			else {
				//log.debug("ResultSetArrayAdapter:: arr[0]!=null");
				return arr[0].getClass();
			}
		}
		else {
			//log.debug("ResultSetArrayAdapter:: arr.length==0");
			return arr.getClass().getComponentType();
		}
	}

	public ResultSetArrayAdapter(Object[] arr, boolean withIndexColumn) {
		this(arr, withIndexColumn, "object");
	}
	
	@Override
	public ResultSetMetaData getMetaData() throws SQLException {
		return new ResultSetArrayMetaData(withIndexColumn, columnName, arrType);
	}
	
	@Override
	public Object getObject(int columnIndex) throws SQLException {
		Object o;
		if(withIndexColumn) {
			if(columnIndex==1) { o = position; }
			else if(columnIndex==2) { o = arr[position]; }
			else { throw new IndexOutOfBoundsException("Index out of bounds: "+columnIndex+" [colCount=2]"); }
		}
		else if(columnIndex==1) { o = arr[position]; }
		else { throw new IndexOutOfBoundsException("Index out of bounds: "+columnIndex+" [colCount=1]"); }
		lastWasNull = (o == null);
		return o;
	}
	
	@Override
	public int findColumn(String columnLabel) throws SQLException {
		if(withIndexColumn) {
			if(INDEX_COLNAME.equals(columnLabel)) { return 1; }
			if(columnName.equals(columnLabel)) { return 2; }
		}
		else if(columnName.equals(columnLabel)) {
			return 1;
		}
		throw new SQLException("unknown column: '"+columnLabel+"'");
	}

	@Override
	public Object getObject(String columnLabel) throws SQLException {
		return getObject(findColumn(columnLabel));
	}

	@Override
	public String getString(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		return o == null ? null : String.valueOf(o);
	}

	@Override
	public String getString(String columnLabel) throws SQLException {
		return getString(findColumn(columnLabel));
	}

	@Override
	public double getDouble(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0d; }
		if(o instanceof Number) {
			return ((Number) o).doubleValue();
		}
		//return Double.NaN;
		throw new SQLException("not a double: "+o);
	}

	@Override
	public double getDouble(String columnLabel) throws SQLException {
		return getDouble(findColumn(columnLabel));
	}

	@Override
	public float getFloat(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0f; }
		if(o instanceof Number) {
			return ((Number) o).floatValue();
		}
		throw new SQLException("not a float: "+o);
	}

	@Override
	public float getFloat(String columnLabel) throws SQLException {
		return getFloat(findColumn(columnLabel));
	}
	
	@Override
	public int getInt(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0; }
		if(o instanceof Number) {
			return ((Number) o).intValue();
		}
		//return Integer.MIN_VALUE;
		throw new SQLException("not an int: "+o);
	}

	@Override
	public int getInt(String columnLabel) throws SQLException {
		return getInt(findColumn(columnLabel));
	}

	@Override
	public short getShort(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0; }
		if(o instanceof Number) {
			return ((Number) o).shortValue();
		}
		throw new SQLException("not a short: "+o);
	}

	@Override
	public short getShort(String columnLabel) throws SQLException {
		return getShort(findColumn(columnLabel));
	}

	@Override
	public byte getByte(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0; }
		if(o instanceof Number) {
			return ((Number) o).byteValue();
		}
		throw new SQLException("not a byte: "+o);
	}

	@Override
	public byte getByte(String columnLabel) throws SQLException {
		return getByte(findColumn(columnLabel));
	}
	
	@Override
	public long getLong(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return 0L; }
		if(o instanceof Number) {
			return ((Number) o).longValue();
		}
		//return Long.MIN_VALUE;
		throw new SQLException("not a long: "+o);
	}

	@Override
	public long getLong(String columnLabel) throws SQLException {
		return getLong(findColumn(columnLabel));
	}
	
	@Override
	public boolean getBoolean(int columnIndex) throws SQLException {
		Object o = getObject(columnIndex);
		if(o == null) { return false; }
		if(o instanceof Boolean) {
			return ((Boolean) o).booleanValue();
		}
		//return false;
		throw new SQLException("not a boolean: "+o);
	}

	@Override
	public boolean getBoolean(String columnLabel) throws SQLException {
		return getBoolean(findColumn(columnLabel));
	}

	// --- AbstractNavigationalResultSet ---
	
	@Override
	protected void updateCurrentElement() {
	}

	@Override
	protected int getRowCount() {
		return arr.length;
	}

	@Override
	protected int getPosition() {
		return position;
	}

	@Override
	protected void setPosition(int position) {
		this.position = position;
	}

}
