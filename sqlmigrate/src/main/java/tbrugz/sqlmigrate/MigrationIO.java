package tbrugz.sqlmigrate;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import tbrugz.sqlmigrate.util.ChecksumUtils;

public class MigrationIO {

	static final Log log = LogFactory.getLog(MigrationIO.class);

	public static final String UNDO_SUFFIX_SQL = ".down.sql";
	public static final String UNDO_SUFFIX_PROPERTIES = ".down.properties";

	private MigrationIO() {}

	public static boolean isUndoScript(String filename) {
		return filename != null && (filename.endsWith(UNDO_SUFFIX_SQL) || filename.endsWith(UNDO_SUFFIX_PROPERTIES));
	}

	// sorts alphanumerically, not by dotted version...
	/*public static String[] listFilesSorted(File dir) {
		String[] files = dir.list();
		Arrays.sort(files);
		return files;
	}*/
	
	public static List<Migration> listMigrations(File dir, boolean splitVersion, boolean getChecksum) throws FileNotFoundException, IOException {
		return listMigrations(Collections.singletonList(dir), splitVersion, getChecksum, false);
	}

	public static List<Migration> listMigrations(File dir, boolean splitVersion, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrations(Collections.singletonList(dir), splitVersion, getChecksum, recursive);
	}

	public static List<Migration> listMigrations(List<File> dirs, boolean splitVersion, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrationsInternal(dirs, splitVersion, getChecksum, recursive, false);
	}

	public static List<Migration> listUndoMigrations(File dir, boolean getChecksum) throws FileNotFoundException, IOException {
		return listUndoMigrations(Collections.singletonList(dir), getChecksum, false);
	}

	public static List<Migration> listUndoMigrations(File dir, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listUndoMigrations(Collections.singletonList(dir), getChecksum, recursive);
	}

	public static List<Migration> listUndoMigrations(List<File> dirs, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrationsInternal(dirs, true, getChecksum, recursive, true);
	}

	static Path resolveDirPath(File dir) {
		try {
			return dir.toPath().toRealPath();
		}
		catch(IOException e) {
			return dir.toPath().toAbsolutePath().normalize();
		}
	}

	static List<Migration> listMigrationsInternal(List<File> dirs, boolean splitVersion, boolean getChecksum, boolean recursive, boolean undoOnly) throws FileNotFoundException, IOException {
		List<Migration> migs = new ArrayList<>();
		Set<Path> visitedDirs = new HashSet<>();
		for(File dir: dirs) {
			if(!dir.isDirectory()) {
				String message = "path '"+dir+"' is not a directory";
				log.error(message);
				throw new IllegalArgumentException(message);
			}
			scanDirectory(dir, splitVersion, getChecksum, recursive, undoOnly, visitedDirs, migs);
		}
		return migs;
	}

	static void scanDirectory(File dir, boolean splitVersion, boolean getChecksum, boolean recursive, boolean undoOnly,
			Set<Path> visitedDirs, List<Migration> migs) throws IOException {
		Path dirPath = resolveDirPath(dir);
		if(!visitedDirs.add(dirPath)) {
			log.debug("skipping already-visited directory: "+dir);
			return;
		}
		//String[] files = listFilesSorted(dir);
		File[] files = dir.listFiles();
		if(files==null) {
			String message = "could not list files in directory '"+dir+"'";
			log.error(message);
			throw new IOException(message);
		}
		for(File file: files) {
			String f = file.getName();
			if(file.isDirectory()) {
				if(!recursive) {
					log.debug("ignored directory: "+f);
				}
				else if(f.startsWith(".") || f.startsWith("_")) {
					log.debug("ignored (special/hidden) directory: "+f);
				}
				else {
					scanDirectory(file, splitVersion, getChecksum, recursive, undoOnly, visitedDirs, migs);
				}
			}
			else if(f.startsWith(".") || f.startsWith("_")) {
				log.debug("ignored (special/hidden) file: "+f);
			}
			else if(undoOnly) {
				if(!isUndoScript(f)) {
					log.debug("ignored non-undo file: "+f);
					continue;
				}
				Long checksum = getChecksum ? ChecksumUtils.getChecksumCRC32(file) : null;
				int idx = f.indexOf('_');
				if(idx > 0) {
					String strVersion = f.substring(0, idx);
					if(!DotVersion.isValidVersion(strVersion)) {
						log.info("ignored undo file (invalid version: ["+strVersion+"]): "+f);
						continue;
					}
					Migration m = new Migration(strVersion, f, checksum);
					m.setScriptSource(ScriptSource.of(file));
					migs.add(m);
				}
				else {
					log.info("ignored undo file (no version): "+f);
				}
			}
			else if(f.endsWith(".sql") || f.endsWith(".properties")) {
				if(splitVersion && isUndoScript(f)) {
					log.debug("ignored undo script: "+f);
					continue;
				}
				// '.sql' - sql script
				// '.properties' - import (csv, xls, ...)
				//XXX: .diff.xml, .diff.json
				//log.info("file: "+f);
				Long checksum = null;
				if(getChecksum) {
					checksum = ChecksumUtils.getChecksumCRC32(file);
				}
				if(splitVersion) {
					int idx = f.indexOf('_');
					if(idx > 0) {
						String strVersion = f.substring(0, idx);
						//DotVersion dv = DotVersion.getDotVersion(strVersion);
						//String rest = f.substring(idx+1);
						if(!DotVersion.isValidVersion(strVersion)) {
							//log.warn("not a valid version: "+strVersion+" [file: "+f+"]");
							log.info("ignored file (invalid version: ["+strVersion+"]): "+f);
							continue;
						}
						Migration m = new Migration(strVersion, f, checksum);
						m.setScriptSource(ScriptSource.of(file));
						migs.add(m);
						//log.info("migration file: "+f+" ; mig: "+m);
					}
					else {
						// repeatable?
						//log.info("repeatable migration file? file: "+f);
						log.info("ignored file (no version): "+f);
					}
				}
				else {
					Migration m = new Migration(null, f, checksum);
					m.setScriptSource(ScriptSource.of(file));
					migs.add(m);
				}
			}
			else {
				log.info("ignored file (unknown extension): "+f);
			}
		}
	}

	/*
	public static boolean hasDuplicatedVersion0(List<Migration> migs) {
		Migration lastMig = null;
		for(Migration m: migs) {
			if(lastMig!=null) {
				//System.out.println("lm="+lastMig.getVersion()+" ; m="+m.getVersion());
				if(lastMig.getVersion().equals(m.getVersion())) {
					log.info("hasDuplicates: last="+lastMig+" ; this="+m);
					return true;
				}
			}
			lastMig = m;
		}
		return false;
	}
	*/
	
	public static void sortMigrationsByVersion(List<Migration> migrations) {
		migrations.sort(new Migration.MigrationVersionComparator());
	}

	public static void sortMigrationsByScript(List<Migration> migrations) {
		migrations.sort(new Migration.MigrationScriptComparator());
	}
	
	public static boolean hasDuplicatedVersions(List<Migration> migs) {
		int originalSize = migs.size();
		Set<DotVersion> versions = new HashSet<>();
		for(Migration m: migs) {
			versions.add(m.getVersion());
		}
		log.debug("hasDuplicates: originalSize="+originalSize+" ; versionsSize="+versions.size());
		return originalSize != versions.size();
	}

	public static Set<DotVersion> getDuplicatedVersions(List<Migration> migs) {
		Set<DotVersion> versions = new HashSet<>();
		Set<DotVersion> duplicates = new TreeSet<>();
		for(Migration m: migs) {
			if(versions.contains(m.getVersion())) {
				duplicates.add(m.getVersion());
			}
			versions.add(m.getVersion());
		}
		return duplicates;
	}
	
	public static Set<DotVersion> getVersionSet(List<Migration> migs) {
		Set<DotVersion> versions = new HashSet<>();
		for(Migration m: migs) {
			versions.add(m.getVersion());
		}
		return versions;
	}
	
	public static <T extends Object> Set<T> diffSets(Set<T> vs1, Set<T> vs2) {
		Set<T> ret = new TreeSet<>(vs1);
		ret.removeAll(vs2);
		return ret;
	}

	/*
	public static Set<DotVersion> diffVersions(Set<DotVersion> vs1, Set<DotVersion> vs2) {
		Set<DotVersion> ret = new TreeSet<>(vs1);
		ret.removeAll(vs2);
		return ret;
	}

	public static Set<String> diffScripts(Set<String> vs1, Set<String> vs2) {
		Set<String> ret = new TreeSet<>(vs1);
		ret.removeAll(vs2);
		return ret;
	}
	*/
	
	public static <T extends Object> Set<T> intersectSets(Set<T> vs1, Set<T> vs2) {
		Set<T> ret = new TreeSet<>(vs1);
		ret.retainAll(vs2);
		return ret;
	}

	public static Set<String> getScriptSet(List<Migration> migs) {
		Set<String> scripts = new HashSet<>();
		for(Migration m: migs) {
			scripts.add(m.getScript());
		}
		return scripts;
	}

	public static boolean hasDuplicatedScripts(List<Migration> migs) {
		int originalSize = migs.size();
		Set<String> scripts = getScriptSet(migs);
		log.debug("hasDuplicatedScripts: originalSize="+originalSize+" ; scriptsSize="+scripts.size());
		return originalSize != scripts.size();
	}

	public static Set<String> getDuplicatedScripts(List<Migration> migs) {
		Set<String> scripts = new HashSet<>();
		Set<String> duplicates = new TreeSet<>();
		for(Migration m: migs) {
			if(scripts.contains(m.getScript())) {
				duplicates.add(m.getScript());
			}
			scripts.add(m.getScript());
		}
		return duplicates;
	}

	public static List<Migration> getMigrationsFromVersion(List<Migration> migs, DotVersion version) {
		List<Migration> ret = new ArrayList<>();
		for(Migration m: migs) {
			if(version.equals(m.getVersion())) {
				ret.add(m);
			}
		}
		return ret;
	}

	public static List<Migration> getMigrationsFromScript(List<Migration> migs, String script) {
		List<Migration> ret = new ArrayList<>();
		for(Migration m: migs) {
			if(script.equals(m.getScript())) {
				ret.add(m);
			}
		}
		return ret;
	}
	
}
