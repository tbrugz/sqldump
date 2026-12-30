package tbrugz.sqlmigrate;

import java.sql.Timestamp;
import java.util.Comparator;

public class Migration {

	public static final String STATUS_EXECUTED = "EXECUTED";
	public static final String STATUS_BASELINED = "BASELINED";

	DotVersion version;
	String script;
	Long crc32;
	Timestamp installedOn;
	String installedBy;
	Long executionTime;
	String runStatus;
	transient ScriptSource scriptSource;
	//executed/run status (executed/not executed);
	//Boolean hasRun; //needed? if migration is present, it has run...
	//(script) sync status (avaiable/not avaiable/checksum mismatch) [NOT NEEDED IN DATABASE] ;	
	//Boolean scriptAvaiable;
	//Boolean checksumMatched;
	
	public Migration(String version, String script, Long crc32) {
		this(version, script, crc32, null, null, null, null);
	}

	public Migration(String version, String script, Long crc32,
			Timestamp installedOn, String installedBy, Long executionTime, String runStatus) {
		this.version = (version==null) ? null : DotVersion.getDotVersion(version);
		this.script = script;
		this.crc32 = crc32;
		this.installedOn = installedOn;
		this.installedBy = installedBy;
		this.executionTime = executionTime;
		this.runStatus = runStatus;
	}
	
	public DotVersion getVersion() {
		return version;
	}
	
	public String getScript() {
		return script;
	}
	
	public Long getCrc32() {
		return crc32;
	}

	public Timestamp getInstalledOn() {
		return installedOn;
	}

	public String getInstalledBy() {
		return installedBy;
	}

	public Long getExecutionTime() {
		return executionTime;
	}

	public String getRunStatus() {
		return runStatus;
	}

	public ScriptSource getScriptSource() {
		return scriptSource;
	}

	public void setScriptSource(ScriptSource scriptSource) {
		this.scriptSource = scriptSource;
	}

	public void setAuditInfo(Timestamp installedOn, String installedBy, Long executionTime, String runStatus) {
		this.installedOn = installedOn;
		this.installedBy = installedBy;
		this.executionTime = executionTime;
		this.runStatus = runStatus;
	}
	
	public String getChecksumString() {
		if(crc32==null) { return "#null#"; } //XXX return "#null#" ??
		return String.valueOf(crc32);
	}
	
	@Override
	public String toString() {
		//return "Migration[v="+version+";s="+script+"]";
		StringBuilder sb = new StringBuilder();
		sb.append("Migration[v=").append(version)
			.append(";s=").append(script)
			.append(";cs=").append(crc32);
		if(runStatus!=null) { sb.append(";st=").append(runStatus); }
		if(installedBy!=null) { sb.append(";by=").append(installedBy); }
		if(installedOn!=null) { sb.append(";on=").append(installedOn); }
		if(executionTime!=null) { sb.append(";ms=").append(executionTime); }
		sb.append("]");
		return sb.toString();
	}
	
	public boolean matchesChecksum(Migration other) {
		if(other==null || crc32==null || other.crc32==null) { return false; }
		return crc32.equals(other.crc32);
	}
	
	public static class MigrationVersionComparator implements Comparator<Migration> {
		@Override
		public int compare(Migration o1, Migration o2) {
			return o1.getVersion().compareTo(o2.getVersion());
		}
	}

	public static class MigrationScriptComparator implements Comparator<Migration> {
		@Override
		public int compare(Migration o1, Migration o2) {
			return o1.script.compareTo(o2.script);
		}
	}
	
}
