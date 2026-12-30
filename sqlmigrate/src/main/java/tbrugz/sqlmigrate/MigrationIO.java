package tbrugz.sqlmigrate;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import tbrugz.sqlmigrate.util.ChecksumUtils;

public class MigrationIO {

	static final Log log = LogFactory.getLog(MigrationIO.class);

	public static final String UNDO_SUFFIX_SQL = ".down.sql";
	public static final String UNDO_SUFFIX_PROPERTIES = ".down.properties";
	public static final String PREFIX_CLASSPATH = "classpath:";
	public static final String PREFIX_FILESYSTEM = "filesystem:";

	public enum MigrationType {
		VERSIONED,
		REPEATABLE,
		UNDO,
	}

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

	public static List<Migration> listVersionedMigrations(File dir, boolean getChecksum) throws FileNotFoundException, IOException {
		return listVersionedMigrations(Collections.singletonList(dir), getChecksum, false);
	}

	public static List<Migration> listVersionedMigrations(File dir, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listVersionedMigrations(Collections.singletonList(dir), getChecksum, recursive);
	}

	public static List<Migration> listVersionedMigrations(List<File> dirs, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrations(dirs, MigrationType.VERSIONED, getChecksum, recursive);
	}

	public static List<Migration> listRepeatableMigrations(File dir, boolean getChecksum) throws FileNotFoundException, IOException {
		return listRepeatableMigrations(Collections.singletonList(dir), getChecksum, false);
	}

	public static List<Migration> listRepeatableMigrations(File dir, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listRepeatableMigrations(Collections.singletonList(dir), getChecksum, recursive);
	}

	public static List<Migration> listRepeatableMigrations(List<File> dirs, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrations(dirs, MigrationType.REPEATABLE, getChecksum, recursive);
	}

	public static List<Migration> listUndoMigrations(File dir, boolean getChecksum) throws FileNotFoundException, IOException {
		return listUndoMigrations(Collections.singletonList(dir), getChecksum, false);
	}

	public static List<Migration> listUndoMigrations(File dir, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listUndoMigrations(Collections.singletonList(dir), getChecksum, recursive);
	}

	public static List<Migration> listUndoMigrations(List<File> dirs, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		return listMigrations(dirs, MigrationType.UNDO, getChecksum, recursive);
	}

	public static List<Migration> listMigrations(List<File> dirs, MigrationType type, boolean getChecksum, boolean recursive) throws FileNotFoundException, IOException {
		List<Migration> migs = new ArrayList<>();
		Set<Path> visitedDirs = new HashSet<>();
		for(File dir: dirs) {
			if(!dir.isDirectory()) {
				String message = "path '"+dir+"' is not a directory";
				log.error(message);
				throw new IllegalArgumentException(message);
			}
			scanDirectory(dir, type, getChecksum, recursive, visitedDirs, migs);
		}
		return migs;
	}

	public static List<Migration> listMigrationsFromLocations(List<String> locations, MigrationType type, boolean getChecksum, boolean recursive) throws IOException {
		return listMigrationsFromLocations(locations, type, getChecksum, recursive, null);
	}

	public static List<Migration> listMigrationsFromLocations(List<String> locations, MigrationType type, boolean getChecksum, boolean recursive, ClassLoader classLoader) throws IOException {
		ClassLoader cl = classLoader != null ? classLoader : defaultClassLoader();
		List<Migration> migs = new ArrayList<>();
		Set<Path> visitedDirs = new HashSet<>();
		Set<String> visitedJarEntries = new HashSet<>();
		for(String location: locations) {
			if(location.startsWith(PREFIX_CLASSPATH)) {
				String resourcePath = normalizeClasspathPath(location.substring(PREFIX_CLASSPATH.length()));
				scanClasspathLocation(location, resourcePath, cl, type, getChecksum, recursive, visitedDirs, visitedJarEntries, migs);
			}
			else {
				String fsPath = location.startsWith(PREFIX_FILESYSTEM)
						? location.substring(PREFIX_FILESYSTEM.length())
						: location;
				File dir = new File(fsPath);
				if(!dir.isDirectory()) {
					String message = "path '"+dir+"' is not a directory";
					log.error(message);
					throw new IllegalArgumentException(message);
				}
				scanDirectory(dir, type, getChecksum, recursive, visitedDirs, migs);
			}
		}
		return migs;
	}

	static ClassLoader defaultClassLoader() {
		ClassLoader cl = Thread.currentThread().getContextClassLoader();
		return cl != null ? cl : MigrationIO.class.getClassLoader();
	}

	static String normalizeClasspathPath(String path) {
		String p = path.trim();
		while(p.startsWith("/")) { p = p.substring(1); }
		while(p.endsWith("/")) { p = p.substring(0, p.length()-1); }
		return p;
	}

	static void scanClasspathLocation(String rawLocation, String resourcePath, ClassLoader cl,
			MigrationType type, boolean getChecksum, boolean recursive,
			Set<Path> visitedDirs, Set<String> visitedJarEntries, List<Migration> migs) throws IOException {
		Enumeration<URL> urls = cl.getResources(resourcePath);
		if(!urls.hasMoreElements()) {
			String message = "classpath location '"+rawLocation+"' not found";
			log.error(message);
			throw new IllegalArgumentException(message);
		}
		while(urls.hasMoreElements()) {
			URL url = urls.nextElement();
			String protocol = url.getProtocol();
			if("file".equals(protocol)) {
				File dir = urlToFile(url);
				if(!dir.isDirectory()) {
					String message = "classpath location '"+rawLocation+"' is not a directory: "+url;
					log.error(message);
					throw new IllegalArgumentException(message);
				}
				scanDirectory(dir, type, getChecksum, recursive, visitedDirs, migs);
			}
			else if("jar".equals(protocol)) {
				scanJar(url, resourcePath, type, getChecksum, recursive, visitedJarEntries, migs);
			}
			else {
				String message = "unsupported URL protocol '"+protocol+"' for classpath location '"+rawLocation+"': "+url;
				log.error(message);
				throw new UnsupportedOperationException(message);
			}
		}
	}

	static File urlToFile(URL url) {
		try {
			return new File(url.toURI());
		}
		catch(URISyntaxException e) {
			return new File(url.getPath());
		}
	}

	static void scanJar(URL jarDirUrl, String resourcePath, MigrationType type, boolean getChecksum, boolean recursive,
			Set<String> visitedJarEntries, List<Migration> migs) throws IOException {
		JarURLConnection conn = (JarURLConnection) jarDirUrl.openConnection();
		URL jarFileUrl = conn.getJarFileURL();
		String jarBase = "jar:" + jarFileUrl.toExternalForm() + "!/";
		String prefix = resourcePath.isEmpty() ? "" : resourcePath + "/";

		if("file".equals(jarFileUrl.getProtocol())) {
			try (JarFile jarFile = new JarFile(urlToFile(jarFileUrl))) {
				scanJarEntries(jarFile, jarBase, prefix, type, getChecksum, recursive, visitedJarEntries, migs);
			}
		}
		else {
			conn.setUseCaches(false);
			try (JarFile jarFile = conn.getJarFile()) {
				scanJarEntries(jarFile, jarBase, prefix, type, getChecksum, recursive, visitedJarEntries, migs);
			}
		}
	}

	static void scanJarEntries(JarFile jarFile, String jarBase, String prefix, MigrationType type, boolean getChecksum, boolean recursive,
			Set<String> visitedJarEntries, List<Migration> migs) throws IOException {
		Enumeration<JarEntry> entries = jarFile.entries();
		while(entries.hasMoreElements()) {
			JarEntry entry = entries.nextElement();
			if(entry.isDirectory()) {
				continue;
			}
			String entryName = entry.getName();
			if(!prefix.isEmpty() && !entryName.startsWith(prefix)) {
				continue;
			}
			String relPath = entryName.substring(prefix.length());
			if(relPath.isEmpty()) {
				continue;
			}
			int lastSlash = relPath.lastIndexOf('/');
			if(lastSlash >= 0) {
				if(!recursive) {
					log.debug("ignored nested jar entry: "+entryName);
					continue;
				}
				if(hasSpecialDirectorySegment(relPath.substring(0, lastSlash))) {
					log.debug("ignored (special/hidden) jar directory entry: "+entryName);
					continue;
				}
			}
			String fileName = (lastSlash >= 0) ? relPath.substring(lastSlash + 1) : relPath;
			if(fileName.startsWith(".") || fileName.startsWith("_")) {
				log.debug("ignored (special/hidden) file: "+fileName);
				continue;
			}
			String entryKey = jarBase + entryName;
			if(!visitedJarEntries.add(entryKey)) {
				log.debug("skipping already-visited jar entry: "+entryKey);
				continue;
			}
			ScriptSource source = ScriptSource.of(fileName, new URL(entryKey));
			processScriptSource(source, type, getChecksum, migs);
		}
	}

	static boolean hasSpecialDirectorySegment(String dirPath) {
		for(String seg: dirPath.split("/")) {
			if(seg.startsWith(".") || seg.startsWith("_")) {
				return true;
			}
		}
		return false;
	}

	static Path resolveDirPath(File dir) {
		try {
			return dir.toPath().toRealPath();
		}
		catch(IOException e) {
			return dir.toPath().toAbsolutePath().normalize();
		}
	}

	static void scanDirectory(File dir, MigrationType type, boolean getChecksum, boolean recursive,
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
					scanDirectory(file, type, getChecksum, recursive, visitedDirs, migs);
				}
			}
			else if(f.startsWith(".") || f.startsWith("_")) {
				log.debug("ignored (special/hidden) file: "+f);
			}
			else {
				processScriptSource(ScriptSource.of(file), type, getChecksum, migs);
			}
		}
	}

	static void processScriptSource(ScriptSource source, MigrationType type, boolean getChecksum, List<Migration> migs) throws IOException {
		String f = source.getName();
		if(type == MigrationType.UNDO) {
			if(!isUndoScript(f)) {
				log.debug("ignored non-undo file: "+f);
				return;
			}
			parseVersionedMigration(source, getChecksum, "undo ", migs);
		}
		else if(f.endsWith(".sql") || f.endsWith(".properties")) {
			// '.sql' - sql script
			// '.properties' - import (csv, xls, ...)
			//XXX: .diff.xml, .diff.json
			//log.info("file: "+f);
			if(type == MigrationType.VERSIONED) {
				if(isUndoScript(f)) {
					log.debug("ignored undo script: "+f);
					return;
				}
				parseVersionedMigration(source, getChecksum, "", migs);
			}
			else {
				Long checksum = getChecksum ? computeChecksum(source) : null;
				Migration m = new Migration(null, f, checksum);
				m.setScriptSource(source);
				migs.add(m);
			}
		}
		else {
			log.info("ignored file (unknown extension): "+f);
		}
	}

	static long computeChecksum(ScriptSource source) throws IOException {
		try (InputStream is = source.openStream()) {
			return ChecksumUtils.getChecksumCRC32(is);
		}
	}

	static void parseVersionedMigration(ScriptSource source, boolean getChecksum, String labelPrefix, List<Migration> migs) throws IOException {
		String f = source.getName();
		int idx = f.indexOf('_');
		if(idx > 0) {
			String strVersion = f.substring(0, idx);
			//DotVersion dv = DotVersion.getDotVersion(strVersion);
			//String rest = f.substring(idx+1);
			if(!DotVersion.isValidVersion(strVersion)) {
				//log.warn("not a valid version: "+strVersion+" [file: "+f+"]");
				log.info("ignored "+labelPrefix+"file (invalid version: ["+strVersion+"]): "+f);
				return;
			}
			Long checksum = getChecksum ? computeChecksum(source) : null;
			Migration m = new Migration(strVersion, f, checksum);
			m.setScriptSource(source);
			migs.add(m);
			//log.info("migration file: "+f+" ; mig: "+m);
		}
		else {
			// repeatable?
			//log.info("repeatable migration file? file: "+f);
			log.info("ignored "+labelPrefix+"file (no version): "+f);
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
