package tbrugz.sqlmigrate;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;

public interface ScriptSource {

	String getName();

	String getLocation();

	InputStream openStream() throws IOException;

	default File getFile() {
		return null;
	}

	static ScriptSource of(File file) {
		return new FileScriptSource(file);
	}

	static ScriptSource of(String name, URL url) {
		return new UrlScriptSource(name, url);
	}

	class FileScriptSource implements ScriptSource {
		final File file;

		public FileScriptSource(File file) {
			if(file==null) {
				throw new IllegalArgumentException("file must not be null");
			}
			this.file = file;
		}

		@Override
		public String getName() {
			return file.getName();
		}

		@Override
		public String getLocation() {
			return file.getPath();
		}

		@Override
		public InputStream openStream() throws IOException {
			return new FileInputStream(file);
		}

		@Override
		public File getFile() {
			return file;
		}

		@Override
		public String toString() {
			return file.getPath();
		}
	}

	class UrlScriptSource implements ScriptSource {
		final String name;
		final URL url;

		public UrlScriptSource(String name, URL url) {
			if(name==null || url==null) {
				throw new IllegalArgumentException("name and url must not be null");
			}
			this.name = name;
			this.url = url;
		}

		@Override
		public String getName() {
			return name;
		}

		@Override
		public String getLocation() {
			return url.toString();
		}

		@Override
		public InputStream openStream() throws IOException {
			return url.openStream();
		}

		@Override
		public String toString() {
			return url.toString();
		}
	}

}
