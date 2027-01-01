# ClickHouse replicator

Copies tables from one ClickHouse server to another over HTTP and then keeps them up to date. It is one Java 21 program with a web dashboard. It needs no ZooKeeper, no cluster and no changes to the source tables.

- **Only reads from the source.** ClickHouse itself refuses every change, see [The source is safe](#the-source-is-safe).
- **Continues where it stopped.** Progress is stored on the destination server, so the replicator can be stopped or killed at any time.
- **Careful with the source.** Load profiles limit threads, parallel copies and MB/s, and switch by schedule (peak hours, weekends).
- **Checks its work.** Every chunk is counted before it becomes visible. Whole tables are compared regularly, and differences are repaired.
- **Creates missing tables** with the definition of the source, including the TTL.

## The source is safe

The replicator cannot delete or change anything on the source:

1. **Read-only mode.** Every request to the source is sent with `readonly = 2`. In this mode, ClickHouse refuses every statement that inserts, changes or deletes data or tables, even for a user with all rights. The configuration cannot switch this off.
2. **Read-only user.** The user that you create on the source below may only read. This lock is independent of the replicator, so please do not enter a user with more rights.
3. **Mixed-up servers.** If somebody enters source and destination the wrong way round, the read-only user already stops it. Apart from that, the replicator never replaces a table whose rows are as new as those on the other side. Where it does replace rows, it keeps the old ones in another table.

The end-to-end tests check this: they give the replicator a user with all rights, look up in the query log of the source that nothing but reading was sent, and also start it with the servers swapped.

On the **destination**, the replicator makes its tables equal to the source, so it does replace and delete rows there. Rows that were in a table before the first run are not deleted, but moved to another table, and only if you allow it.

## Where to run it

Run it **on the destination server**. The source then only answers read queries, which the load profiles limit, and the data crosses the network once. Nothing has to be installed on the source.

The destination server must reach the HTTP port of the source (8123 by default). The replicator itself costs little there, because it passes on compressed blocks without unpacking them: about half a CPU core while it copies 200 MB/s, next to nothing in between, and 0.5 to 1 GB of memory. Any other machine that reaches both servers works as well, but then all data passes through its network, too.

## Quick start

### 1. Create the users

On the **source** (may only read):

```sql
CREATE USER replicator IDENTIFIED WITH sha256_password BY 'CHANGE_ME' SETTINGS readonly = 2;
GRANT SELECT ON pae.* TO replicator;
GRANT SELECT ON system.parts TO replicator;
GRANT SELECT ON system.mutations TO replicator;
```

On the **destination**:

```sql
CREATE USER replicator IDENTIFIED WITH sha256_password BY 'CHANGE_ME';
GRANT SELECT, INSERT, ALTER, CREATE DATABASE, CREATE TABLE, DROP TABLE, TRUNCATE ON pae.* TO replicator;
GRANT SELECT, INSERT, ALTER, CREATE DATABASE, CREATE TABLE, DROP TABLE, TRUNCATE ON replicator.* TO replicator;
GRANT SELECT ON system.parts TO replicator;
```

The database `replicator` on the destination holds the progress and the scratch tables. It is created automatically.

If ClickHouse refuses `CREATE USER`, your own user lacks the right to manage users: set `<access_management>1</access_management>` for it in `users.xml`.

### 2. Install

Put this folder on the server, for example as `/opt/clickhouse-replicator`:

```bash
cd /opt/clickhouse-replicator
cp deploy/application.example.yml application.yml
chmod 600 application.yml     # it contains the passwords
```

Edit `application.yml`: the source's address, the passwords and the list of tables.

If `clickhouse-replicator.jar` is not in the folder, build it with `mvn package` and copy it there from `target/`.

**Java.** The replicator needs Java 21 or newer. If the server has an older one, such as Java 11, leave that as it is and give the replicator its own, in the folder `jre`. The scripts and the service use the Java in this folder if there is one, and nothing else on the server notices it. If the folder is missing, download a Java 21 runtime (JRE) for Linux as a `.tar.gz` file, for example from [adoptium.net](https://adoptium.net/temurin/releases/?version=21&os=linux&package=jre), and unpack it:

```bash
mkdir jre
tar -xzf OpenJDK21U-jre_*.tar.gz -C jre --strip-components=1
jre/bin/java -version
```

System updates do not reach this Java. To update it, stop the replicator and replace the folder.

### 3. Do a dry run

```bash
./startup-ch-replicator.sh --check
```

This changes nothing. It reports for each table whether it can be replicated, and what would happen on the first run. If Linux answers "Permission denied", run `chmod +x *.sh` once.

**If a destination table is missing**, it is created with the definition of the source. For a different one (sort key, column types, storage policy and so on), create the table yourself first. Columns are matched by name, and `--check` lists the ones that differ. A column with another type is converted, but left out of checksums. Only `__insertTime`, the date/time column by which the table is cut into chunks, and the columns used in the TTL need the same type on both sides.

**If a destination table already has rows**, the replicator refuses to touch it until you set `overwriteExisting: true` for that table. On the first run, the rows are then moved to a table named like `outright_price_replaced_20261231113000`, which you can drop when you no longer need it. Later runs do not repeat this, even if the setting stays. If those rows are as new as the ones on the source, the replicator still refuses, because the servers might be mixed up. In that case, empty the table yourself.

### 4. Start it

```bash
./startup-ch-replicator.sh      # runs in the background, also after you log out
./shutdown-ch-replicator.sh     # the next start continues where this one stopped
```

If it cannot start, the script says why. The log is `logs/replicator.log`.

After a reboot or a crash you have to start it again. To have Linux do that, [run it as a service](#run-it-as-a-service).

### 5. Open the dashboard

The dashboard is a web page that the replicator serves itself. You open it in the browser on your own computer; the server needs no desktop.

It has no login, so by default only the server itself can reach it, on port 8080. From your own computer, open a tunnel, leave it open, and go to <http://localhost:8080>:

```bash
ssh -L 8080:localhost:8080 USER@DESTINATION_HOST
```

In PuTTY, the same is under *Connection > SSH > Tunnels*: source port `8080`, destination `localhost:8080`, *Add*.

To open it to your network instead, set `server.address: 0.0.0.0`, restart the replicator, and go to `http://DESTINATION_HOST:8080`. Anyone who can reach that port can then pause the replicator, change the load profile and start checks, but not change any data.

## Run it as a service

systemd then starts the replicator when the server boots, and again if it crashes. It runs as a user of its own, who needs to own the folder:

```bash
./shutdown-ch-replicator.sh     # in case it is running
sudo useradd --system --home-dir /opt/clickhouse-replicator clickhouse-replicator
sudo chown -R clickhouse-replicator /opt/clickhouse-replicator
sudo cp deploy/clickhouse-replicator.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now clickhouse-replicator
journalctl -u clickhouse-replicator -f
```

Change the service file first if the folder is not `/opt/clickhouse-replicator`. From then on, use `sudo systemctl start clickhouse-replicator` and `stop` in place of the two scripts.

## Load profiles

A profile says how hard the replicator may work. The schedule picks one by time; the first matching rule wins. You can also fix a profile on the dashboard, until you choose "By schedule" again or restart. All settings take effect within a second or two, also for copies that are already running, except that a running query keeps its number of threads.

| Setting | Meaning | peak | offpeak | weekend |
|---|---|---|---|---|
| `parallelChunks` | chunks copied at the same time, over all tables | 1 | 2 | 8 |
| `sourceThreads` | threads per query on the source | 2 | 4 | 16 |
| `maxMBps` | limit for all transfers together; 0 = unlimited | 50 | 200 | 0 |
| `backfill` | whether the initial copy may run | false | true | true |
| `syncEvery` | how often new rows are fetched; 0 = not at all | 1h | 15m | 15m |
| `checks` | comparisons that may start: `NONE`, `COUNTS` or `FULL` | NONE | COUNTS | FULL |

By default, *peak* is Monday to Friday 08:00 to 20:00, *weekend* is Saturday 06:00 to Monday 05:00, both Singapore time, and *offpeak* is the rest. Change this under `schedule`. The weekend covers the hours in which the forex market is closed all year: it closes and opens at 17:00 in New York, which is 05:00 or 06:00 in Singapore, depending on daylight saving.

- Each parallel chunk needs about 1.5 GB of memory in ClickHouse on the destination server while it is written.
- To make the initial copy start at once at full speed, choose "Always weekend" on the dashboard.

## Configuration

Everything goes into `application.yml` next to the jar. [deploy/application.example.yml](deploy/application.example.yml) shows the common settings; these are the others, all under `replicator:`. Durations are written like `30s`, `15m`, `6h` or `6d`. The replicator does not start with a setting it does not know, so a misspelled limit cannot go unnoticed.

| Setting | Default | Meaning |
|---|---|---|
| `safetyLag` | 15m | Rows are left alone until they are this old, because an insert that began earlier may still be running |
| `maxLag` | 12h | The dashboard shows an alarm if a table is further behind |
| `chunkRows` | 5000000 | Rows per chunk. A chunk is copied and verified as a unit, and starts over if it is interrupted |
| `smallTableRows` | 20000000 | Tables up to this size are compared completely after every update on the source |
| `countCheckEvery` | 6h | How often row counts are compared (small tables: contents) |
| `fullCheckEvery` | 6d | How often the contents of large tables are compared |
| `maxPartsPerPartition` | 300 | Copying waits while a destination partition has more parts than this, so that merges can catch up |
| `stateDatabase` | replicator | Database for progress and scratch tables on the destination |
| `sourceSettings`, `destinationSettings` | | Extra ClickHouse settings for every query, for example `sourceSettings: { max_memory_usage: "10000000000" }` |

## How it works

1. **Plan.** The source counts rows per minute of event time (the first date/time column of the sort key). From that, the table is cut into chunks of about 5 million rows, and the plan is saved.
2. **Copy.** Each chunk is streamed, compressed, into a scratch table on the destination, and counted on both sides. Then it is moved into the real table, which does not copy the data again.
3. **Follow.** Every `syncEvery`, rows whose `__insertTime` falls between the last cut-off and a new one become new chunks. Each range includes its start and excludes its end, so rows with the same `__insertTime` always stay together. After a downtime, this simply covers more time. Parts of the source table that are older than the last cut-off are skipped, so this stays cheap on a table with billions of rows.
4. **Check.** Both sides are compared by hour, or by partition for small tables: either by row count, or by a checksum over every column of every row. Whatever differs is copied again.

If the replicator dies while a chunk is being moved, the next run removes that chunk's rows from the destination and copies it again, so nothing is lost or doubled.

**TTL.** Rows are copied even if they expire soon, and the destination removes them by its own TTL. Rows that expire within two hours are left out of comparisons, since either server may already have deleted them.

**Updates** (`ALTER TABLE ... UPDATE`) do not change `__insertTime`, so they are found by comparing contents:

| Table | When updated rows are corrected |
|---|---|
| up to `smallTableRows` | after the update has finished, with the next sync |
| larger | with the next full check: at the weekend, or when you press "Contents" on the dashboard |

**Wrong insert times.** A row is copied with whatever `__insertTime` it has. But as new rows are found by that time, a row with a wrong one arrives later:

| `__insertTime` | When the row arrives |
|---|---|
| long ago, like 1970 | with the next check |
| more than a day ahead, like the year 2200 | with the next check; the dashboard shows how many such rows there are |
| less than a day ahead | when that time has come, or with the first check after it |

With the default settings there is a check at least every 12 hours, once the initial copy is finished. The initial copy itself includes all of these rows except for the last kind. Text that is no date, such as `5-2200`, cannot be in the column, as ClickHouse refuses to insert it.

## Operation

**Monitoring.** Prometheus metrics are at `/actuator/prometheus`, a health check at `/actuator/health`. Useful alerts:

| Condition | Meaning |
|---|---|
| `replicator_lag_seconds > 43200` | a table is more than 12 hours behind |
| `replicator_ready == 0` for 10 minutes | a table cannot be replicated; the dashboard says why |
| `replicator_chunks_failing > 0` for 30 minutes | copying keeps failing |
| `replicator_differences_unresolved > 0` | a check found differences and could not repair them |

**Add a table:** add it to `tables` and restart the replicator.

**Install a new version:** stop the replicator, replace `clickhouse-replicator.jar`, and start it again.

**Change columns:** stop the replicator, change the table on both servers, and start it again. Columns are matched by name. Columns that exist on only one side are left out, and the dashboard says so.

**Copy a table again from the start:** stop the replicator, run this on the destination, set `overwriteExisting: true` for the table, and start it again. The previous copy is kept in another table. Drop that one to free the disk space; its name is on the dashboard and in the log.

```sql
ALTER TABLE replicator.chunks DELETE WHERE table = 'pae.outright_price' SETTINGS mutations_sync = 1;
```

**Do not delete the `replicator` database** on the destination while you want to continue. Without it, every table counts as new.

## Limits

- The source tables must use the `MergeTree` engine and have a column that is filled with `now()` on insert.
- Rows that become visible later than `safetyLag` after their `__insertTime` are missed at first. The next check finds them.
- Deletes on the source are not copied, apart from TTL. If the destination has rows in an hour or partition that is empty on the source, a check reports them and leaves them alone.
- While a large table is repaired, the rows of the affected hours are missing for a moment. Small tables are swapped in one step.
- Materialized views on the destination tables do not see the rows, because these arrive by moving partitions.
- A TTL on a single column (as opposed to the whole table) can cause needless repairs, as the two servers clear such values at different times.
- Nothing else should write to the replicated tables on the destination, because checks would undo it. If you want to work with the destination instead of the source, for example after a failure, stop the replicator first.
- Run only one replicator per destination.

## Development

```bash
mvn package                                                 # builds target/clickhouse-replicator.jar and runs the unit tests
python3 e2e/features.py --clickhouse /usr/bin/clickhouse    # every feature once
python3 e2e/faults.py --clickhouse /usr/bin/clickhouse      # copying while things go wrong
python3 e2e/scripts.py                                       # the start and stop scripts
```

The first two end-to-end tests take two to three minutes and start two ClickHouse servers of their own, with data in a temporary directory. `faults.py` kills the replicator and both servers, cuts transfers, and loses or delays requests and answers, while rows are inserted and updated. At the end, both sides must hold exactly the same rows.
