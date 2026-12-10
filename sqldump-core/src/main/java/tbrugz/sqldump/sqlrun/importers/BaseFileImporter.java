package tbrugz.sqldump.sqlrun.importers;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import tbrugz.sqldump.sqlrun.def.Constants;
import tbrugz.sqldump.util.FileUtils;
import tbrugz.sqldump.util.Utils;

public abstract class BaseFileImporter extends BaseImporter {

	String importFile = null;
	File importDir = null;
	String importFilesGlob = null;
	List<String> skipLineOnNullCols;
	int[] skipLineOnNullColsIdxs;

	@Override
	public void setProperties(Properties prop) {
		super.setProperties(prop);
		String prefix = Constants.PREFIX_EXEC + execId + DOT;
		
		importFile = prop.getProperty(prefix+Constants.SUFFIX_IMPORTFILE);
		String importDirStr = prop.getProperty(prefix+Constants.SUFFIX_IMPORTDIR);
		if(importDirStr!=null) {
			importDir = new File(importDirStr);
		}
		String importFiles = prop.getProperty(prefix+Constants.SUFFIX_IMPORTFILES);
		importFilesGlob = prop.getProperty(prefix+Constants.SUFFIX_IMPORTFILES_GLOB);
		if(importFiles!=null && importFilesGlob==null) {
			// importFilesGlob is the default
			importFilesGlob = importFiles;
		}
		skipLineOnNullCols = Utils.getStringListFromProp(prop, prefix+Constants.SUFFIX_SKIP_ON_NULL_COLS, ",");
		initSkipLineOnNullColsIdxs();
	}
	
	@Override
	public long importFilesGlob(String filesGlobPattern, File importDir) throws IOException, SQLException {
		long ret = 0;
		if(importDir==null) {
			importDir = FileUtils.getInitDirForPath(filesGlobPattern);
		}
		log.info("importing files with glob pattern '"+filesGlobPattern+"' from dir '"+importDir+"'");
		List<String> files = FileUtils.getFilesGlobAsString(importDir, filesGlobPattern);
		if(files==null || files.size()==0) {
			log.warn("no files in dir '"+importDir+"'...");
		}
		else {
			for(String file: files) {
				log.info("importing file: "+file);
				ret += importStream(new FileInputStream(file));
				//filesImported++;
			}
		}
		return ret;
	}

	void initSkipLineOnNullColsIdxs() {
		if(skipLineOnNullCols==null) { return; }
		skipLineOnNullColsIdxs = new int[skipLineOnNullCols.size()];
		int i=0;
		for(String s: skipLineOnNullCols) {
			if(Utils.isInteger(s)) {
				skipLineOnNullColsIdxs[i++] = Integer.parseInt(s)-1; //1-based index
			}
			else if(columnNames!=null){
				int idx = columnNames.indexOf(s);
				skipLineOnNullColsIdxs[i++] = idx;
			}
			else {
				throw new IllegalStateException("unknown column: "+s);
			}
		}
		log.info("skip-line-on-null-cols: cols="+skipLineOnNullCols+" indexes="+Arrays.toString(skipLineOnNullColsIdxs));
	}
	
}
