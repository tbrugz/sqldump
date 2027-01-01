
sqlmigrate
==========

Tool to ease/automate database migration tasks.

sqlmigrate supports the following tasks (actions):

1. **status**: checks the migration control table (and lock table when enabled) and reports applied, pending, and undoable migrations along with any integrity warnings (*no changes are performed in the database*).

2. **setup**: creates or evolves the control table (`SQLMIGRATE_HISTORY` by default, plus `SQLMIGRATE_LOCK` when locking is enabled) and optionally baselines existing migrations (*only control tables are created/updated by this task*).

3. **migrate**: executes pending versioned and repeatable migrations (*changes are performed in the database and the control table is updated accordingly*).

4. **setup-and-migrate**: runs both *setup* and *migrate* tasks in order.

5. **validate**: verifies control table schema, duplicates, applied checksums/script names, out-of-order pending migrations, undo scripts, and repeatable migrations — failing if any validation errors are found (*read-only*).

6. **repair**: reconciles migration history metadata (checksums, renamed scripts, optional removal of missing scripts, and optional force-release of a stuck lock) without executing migration scripts.

7. **undo**: reverts applied versioned migrations in descending version order using matching `.down.<ext>` scripts and removes them from the history table.

Variables like the control table's name and migration locations are usually defined in a properties file. An example file with all available properties can be seen at [doc/sqlmigrate.template.properties](doc/sqlmigrate.template.properties).


migration types
---------------

There are two migration types, plus optional undo scripts for versioned migrations:

- **Versioned migrations**: executed once in version-ascending order. Their CRC32 checksums are stored and verified on `validate` and `migrate`.
- **Repeatable migrations**: executed in filename-ascending order whenever new or when their contents change (CRC32 checksum mismatch). Repeatable migrations always run after versioned migrations.
- **Undo (down) scripts**: optional rollback scripts paired with versioned migrations by version using the `.down.<ext>` suffix, executed in version-descending order by the `undo` task.


common properties
-----------------

As shown in [doc/sqlmigrate.template.properties](doc/sqlmigrate.template.properties), all properties are preceded by `sqlmigrate.`.

* `action` - task to execute (`status`, `setup`, `migrate`, `setup-and-migrate`, `validate`, `repair`, `undo`); may also be passed as a CLI argument
* `migration-table` - name of the migration control table (`SQLMIGRATE_HISTORY` by default)
* `schema-name` - name of the control table's schema (if needed; also used for the lock table)
* `migrations-dir` - comma-separated list of directories or classpath locations containing versioned (and `.down.`) migrations (`.` by default)
* `migrations-dir.recursive` - recursively scan subdirectories of `migrations-dir` (`false` by default)
* `repeatable-migrations-dir` - comma-separated list of directories or classpath locations containing repeatable migrations (disabled by default)
* `repeatable-migrations-dir.recursive` - recursively scan subdirectories of `repeatable-migrations-dir` (defaults to `migrations-dir.recursive`)
* `installed-by` - optional override for the `installed_by` audit column (defaults to DB user, falling back to OS user; set empty to store `NULL`)
* `dry-run` - simulates a task without performing any change in the database (`false` by default)
* `failonerror` - abort with an exception on errors (`true` by default)
* `scripts-charset` - charset of the scripts (`UTF-8` by default)
* `replace-placeholders` - enable `${prop}` substitution from loaded properties in `.sql` scripts (`false` by default)
* `replace-placeholders.fail-on-unresolved` - fail if any `${...}` placeholder remains unresolved when `replace-placeholders=true` (`true` by default)


versions, script syntax & locations
-----------------------------------

A script version is a sequence of integers separated by dots (`.`) or hyphens (`-`).

- **Versioned migration**: `<version>_<script-name>.<sql|properties>` (e.g. `1.0_create_users.sql`)
- **Undo (down) migration**: `<version>_<script-name>.down.<sql|properties>` (e.g. `1.0_create_users.down.sql`)
- **Repeatable migration**: `<script-name>.<sql|properties>` (e.g. `v_active_users.sql`)

Files (and subdirectories when recursive scanning is enabled) whose names start with `.` or `_` are ignored.

A `.sql` migration file is tokenized into statements and executed on the database. A `.properties` file is processed as an sqlrun-importer (for importing `.csv` & `.xls`/`.xlsx` files).

### placeholder / variable substitution (opt-in)

When `sqlmigrate.replace-placeholders=true`, `${prop}` placeholders in `.sql` scripts (versioned, repeatable, and `.down.sql`) are substituted before execution using `ParametrizedProperties.replaceProps(sql, papp)`:

- Resolves any property already loaded in `sqlmigrate` (from the properties file, `@includes`, `-D<key>=<value>`, or `sqlmigrate.*` settings like `${sqlmigrate.schema-name}`)
- Supports fallback chains (`${schema|sqlmigrate.schema-name}`) and environment variables (`${env.APP_ENV}`)
- Checksums (`crc32`) are computed on the raw script before substitution so the same script validates identically across environments
- Unresolved placeholders fail fast by default (`sqlmigrate.replace-placeholders.fail-on-unresolved=true`); set to `false` to warn and leave literal `${...}` untouched

### locations (`filesystem:` & `classpath:`)

Both `migrations-dir` and `repeatable-migrations-dir` accept comma-separated entries with optional prefixes:

- `filesystem:<path>` (or unprefixed `<path>`, the default): scans directories on disk
- `classpath:<resource-path>`: scans exploded classpath directories and packaged JARs via `ClassLoader.getResources(...)`

Example mixing classpath and filesystem locations:

```properties
sqlmigrate.migrations-dir=classpath:db/core, filesystem:/home/user/project-x/migrations
sqlmigrate.migrations-dir.recursive=true
```

Scripts from all listed locations are merged and sorted globally by version (for versioned/undo) or filename (for repeatables). Duplicate versions or duplicate repeatable filenames across locations fail fast. Note that `.properties` importer scripts are supported on filesystem and exploded classpath directories, not inside packaged JARs.


control tables & concurrency locking
------------------------------------

### history table (`SQLMIGRATE_HISTORY`)

Managed automatically by `setup` (including evolving existing tables with new columns via `ALTER TABLE`):

- `script` (`VARCHAR(1000)`, PK) - script filename
- `version` (`VARCHAR(100)`, UNIQUE, nullable) - parsed version (`NULL` for repeatable migrations)
- `crc32` (`NUMERIC(10)`, nullable) - CRC32 checksum of the script
- `installed_on` (`TIMESTAMP`, nullable) - timestamp when applied, baselined, or re-executed
- `installed_by` (`VARCHAR(100)`, nullable) - DB/OS user or configured `installed-by` value
- `execution_time` (`NUMERIC(10)`, nullable) - script execution time in milliseconds (`0` for baselined rows)
- `run_status` (`VARCHAR(20)`, nullable) - `EXECUTED` or `BASELINED`

### concurrency locking (opt-in)

To prevent concurrent migration runs against the same database, enable table-based locking:

- `use-lock` (`true` or `false` - default is `false`) - enables locking during `migrate`, `setup` (baseline), `repair`, and `undo` (skipped on `dry-run`)
- `lock-table` - name of the lock table (`SQLMIGRATE_LOCK` by default, created in `schema-name` if set)
- `lock-wait-seconds` - seconds to wait/retry acquiring the lock before failing (`0` by default = fail immediately; must be `>= 0`)

When `use-lock=true`, `setup` creates the lock table alongside the history table. If a process crashes leaving a stale lock row, use `repair` with `sqlmigrate.repair-release-lock=true` to clear it.


tasks
-----


### `status` task

Checks the `migration-table` (and `lock-table` when `use-lock=true`) schema, reports applied, pending, and undoable migrations, and logs warnings for any integrity issues (duplicates, missing/modified/renamed scripts, out-of-order pending migrations, orphan `.down.` scripts). Does not modify the database or fail on warnings.


### `setup` task

Checks the `migration-table` (and `lock-table` when `use-lock=true`) to see if it has the required columns. If not, issues DDL commands (`CREATE TABLE`, `ALTER TABLE`, ...) to conform the table to the expected schema. Optionally populates (baselines) the history table with existing migrations without executing them.

Baseline properties:

- `baseline` (`true` or `false` - default is `false`) - populates versioned migrations into the history table with `run_status=BASELINED` and `execution_time=0`
- `baseline-version` - optional inclusive upper-bound version to baseline
- `baseline-repeatables` (`all` or `none`, default is neither) - `all` inserts pending repeatable migrations, `none` removes all repeatable rows


### `migrate` task

Validates applied versioned migrations (by default), checks for out-of-order migrations, and executes pending versioned migrations followed by new/updated repeatable migrations. Each migration is committed in its own transaction (rolled back on SQL error).

Migrate properties:

- `target-version` - optional inclusive upper-bound version to migrate up to
- `max-migrations` - optional maximum number of versioned migrations to run in a single execution (`>= 0`)
- `validate-on-migrate` (`true` or `false` - default is `true`) - validates applied versioned migrations (checksums, script names, missing files) before executing pending migrations
- `allow-out-of-order` (`true` or `false` - default is `false`) - allows running pending versioned migrations older than the latest already-applied version


### `setup-and-migrate` task (or `setup_and_migrate`)

Runs the **setup** task and the **migrate** task — in this order. Baseline properties are not allowed with `setup-and-migrate`.


### `validate` task

Read-only integrity check suitable for CI/CD gates. Fails (throws `IllegalStateException` when `failonerror=true`) if any of the following are detected:

- History table (or lock table when `use-lock=true`) is missing or needs schema updates
- Duplicate versioned, undo, or repeatable scripts
- Applied versioned or repeatable migrations missing from disk/classpath
- Applied versioned checksum mismatch or script rename
- Out-of-order pending versioned migrations (when `allow-out-of-order=false`)
- Orphan `.down.` undo scripts with no corresponding forward (up) migration


### `repair` task

Reconciles metadata in `migration-table` without executing migration scripts (preserving original `installed_on`, `installed_by`, `execution_time`, and `run_status`). Supports `dry-run` and `use-lock`.

Repair properties:

- `repair-checksums` (`true` or `false` - default is `true`) - updates mismatched and legacy `NULL` checksums for applied versioned migrations
- `repair-script-names` (`true` or `false` - default is `true`) - updates renamed script filenames for applied versioned migrations
- `repair-remove-missing` (`true` or `false` - default is `false`) - removes applied versioned (and repeatable) history rows missing from disk/classpath
- `repair-versions` - optional comma-separated list of versions to restrict repair to (e.g. `1.0, 2.1`)
- `repair-release-lock` (`true` or `false` - default is `false`) - force-releases a stuck concurrency lock row


### `undo` task

Reverts applied versioned migrations in descending version order using matching `<version>_<name>.down.<sql|properties>` scripts in `migrations-dir`, deleting each reverted row from the history table and committing per migration. Repeatable migrations are not affected.

Before executing any rollback SQL, `undo` performs pre-flight checks for duplicate versions, orphan `.down.` scripts (with no corresponding forward script), and missing `.down.` scripts for any version in scope.

Undo scope properties:

- **Default (neither `target-version` nor `max-migrations` set)**: reverts only the **1** latest applied versioned migration
- `target-version` - optional inclusive lower-bound floor (reverts all applied versions strictly greater than `target-version`)
- `max-migrations` - optional maximum number of versioned migrations to revert (`>= 0`); if combined with `target-version`, stops at whichever limit is reached first


importers
---------

Importer (`.properties`) files are processed like an sqlrun-importer execution. The importer to be used is selected by the `import` property using the file extension:

- CSVImporter: `csv`, `ssv`, `scsv`, `tsv`, `psv`
- XlsImporter: `xls`, `xlsx`

Example of an importer `.properties` file:

```properties
import=csv

importfile=${propfilebasedir}/../data/dept.csv
1st-line-as-column-names=true
insertsql=insert into dept (id, name, parent_id) values ( ?, ?, ? )
statement-before=delete from dept
#statement-after=update dept set ...
```


command line
------------

```sh
sqlmigrate <action/task> [-propfile=<path-to-properties-file>] [-Dproperty-name=property-value]...
```

Examples:

```sh
sqlmigrate status -propfile=sqlmigrate.properties
sqlmigrate setup-and-migrate -propfile=sqlmigrate.properties -Dsqlmigrate.use-lock=true
sqlmigrate validate -propfile=sqlmigrate.properties
sqlmigrate undo -propfile=sqlmigrate.properties -Dsqlmigrate.target-version=1.0
```
