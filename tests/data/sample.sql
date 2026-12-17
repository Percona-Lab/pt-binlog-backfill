# The proper term is pseudo_replica_mode, but we use this compatibility alias
# to make the statement usable on server versions 8.0.24 and older.
/*!50530 SET @@SESSION.PSEUDO_SLAVE_MODE=1*/;
/*!50003 SET @OLD_COMPLETION_TYPE=@@COMPLETION_TYPE,COMPLETION_TYPE=0*/;
DELIMITER /*!*/;
# at 4
#261216  8:26:57 server id 101  end_log_pos 127 CRC32 0xdd1dddf5 	Start: binlog v 4, server v 9.7.1 created 261216  8:26:57 at startup
ROLLBACK/*!*/;
BINLOG '
UUsiaw9lAAAAewAAAH8AAAAAAAQAOS43LjEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
AAAAAAAAAAAAAAAAAABRSyJrEwANAAgAAAAABAAEAAAAYwAEGggAAAAAAAACAAAACgoKKioAEjQA
CigAAAH13R3d
'/*!*/;
/*!50616 SET @@SESSION.GTID_NEXT='AUTOMATIC'*//*!*/;
# at 127
# at 158
# at 237
# at 471
#261216  8:27:10 server id 101  end_log_pos 518 CRC32 0xd6f0a659 	Rotate to mysql-bin.000002  pos: 4
# at 4
#261216  8:27:10 server id 101  end_log_pos 127 CRC32 0xbe3493b3 	Start: binlog v 4, server v 9.7.1 created 261216  8:27:10
# Warning: this binlog is either in use or was not closed properly.
BINLOG '
Xksiaw9lAAAAewAAAH8AAAABAAQAOS43LjEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
AAAAAAAAAAAAAAAAAAAAAAAAEwANAAgAAAAABAAEAAAAYwAEGggAAAAAAAACAAAACgoKKioAEjQA
CigAAAGzkzS+
'/*!*/;
/*!50616 SET @@SESSION.GTID_NEXT='AUTOMATIC'*//*!*/;
# at 127
# at 198
# at 277
#261216  8:27:18 server id 101  end_log_pos 348 CRC32 0xc523de69 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
SET @@session.pseudo_thread_id=12/*!*/;
SET @@session.foreign_key_checks=1, @@session.sql_auto_is_null=0, @@session.unique_checks=1, @@session.autocommit=1/*!*/;
SET @@session.sql_mode=1168113696/*!*/;
SET @@session.auto_increment_increment=1, @@session.auto_increment_offset=1/*!*/;
/*!\C utf8mb4 *//*!*/;
SET @@session.character_set_client=255,@@session.collation_connection=255,@@session.collation_server=255/*!*/;
SET @@session.lc_time_names=0/*!*/;
SET @@session.collation_database=DEFAULT/*!*/;
/*!80011 SET @@session.default_collation_for_utf8mb4=255*//*!*/;
BEGIN
/*!*/;
# at 348
#261216  8:27:18 server id 101  end_log_pos 402 CRC32 0x43727498 	Table_map: `app`.`a` mapped to number 105
# at 402
#261216  8:27:18 server id 101  end_log_pos 445 CRC32 0x128c2a3d 	Delete_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAJIBAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wCYdHJD
ZksiayBlAAAAKwAAAL0BAAAAAGkAAAAAABEAAgAC/wABAAAAAmExPSqMEg==
'/*!*/;
# at 445
#261216  8:27:18 server id 101  end_log_pos 476 CRC32 0x1fad9a93 	Xid = 33
COMMIT/*!*/;
# at 476
# at 555
#261216  8:27:18 server id 101  end_log_pos 626 CRC32 0x7a0f806e 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 626
#261216  8:27:18 server id 101  end_log_pos 680 CRC32 0x87e16fa0 	Table_map: `app`.`a` mapped to number 105
# at 680
#261216  8:27:18 server id 101  end_log_pos 724 CRC32 0xc637db6a 	Write_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAKgCAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wCgb+GH
Zksiax5lAAAALAAAANQCAAAAAGkAAAAAABEAAgAC/wAHAAAAA25ld2rbN8Y=
'/*!*/;
# at 724
#261216  8:27:18 server id 101  end_log_pos 755 CRC32 0xb7183d90 	Xid = 34
COMMIT/*!*/;
# at 755
# at 834
#261216  8:27:18 server id 101  end_log_pos 914 CRC32 0x6c480313 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 914
#261216  8:27:18 server id 101  end_log_pos 968 CRC32 0x856976fa 	Table_map: `app`.`a` mapped to number 105
# at 968
#261216  8:27:18 server id 101  end_log_pos 1021 CRC32 0xab004278 	Update_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAMgDAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wD6dmmF
Zksiax9lAAAANQAAAP0DAAAAAGkAAAAAABEAAgAC//8AAgAAAAJhMgACAAAAA2EyeHhCAKs=
'/*!*/;
# at 1021
#261216  8:27:18 server id 101  end_log_pos 1052 CRC32 0x826d36ee 	Xid = 35
COMMIT/*!*/;
# at 1052
# at 1131
#261216  8:27:18 server id 101  end_log_pos 1202 CRC32 0x1c139129 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 1202
#261216  8:27:18 server id 101  end_log_pos 1256 CRC32 0x1da1ece9 	Table_map: `app`.`a` mapped to number 105
# at 1256
#261216  8:27:18 server id 101  end_log_pos 1300 CRC32 0x63b3bd45 	Delete_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAOgEAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wDp7KEd
ZksiayBlAAAALAAAABQFAAAAAGkAAAAAABEAAgAC/wAHAAAAA25ld0W9s2M=
'/*!*/;
# at 1300
#261216  8:27:18 server id 101  end_log_pos 1331 CRC32 0xcece2a5c 	Xid = 36
COMMIT/*!*/;
# at 1331
# at 1410
#261216  8:27:18 server id 101  end_log_pos 1481 CRC32 0x2a8d5622 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 1481
#261216  8:27:18 server id 101  end_log_pos 1535 CRC32 0xdedf0d1e 	Table_map: `app`.`a` mapped to number 105
# at 1535
#261216  8:27:18 server id 101  end_log_pos 1586 CRC32 0x3bbf2067 	Delete_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAP8FAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wAeDd/e
ZksiayBlAAAAMwAAADIGAAAAAGkAAAAAABEAAgAC/wADAAAAAmEzAAQAAAACYTRnIL87
'/*!*/;
# at 1586
#261216  8:27:18 server id 101  end_log_pos 1617 CRC32 0xd21d0d88 	Xid = 37
COMMIT/*!*/;
# at 1617
# at 1696
#261216  8:27:18 server id 101  end_log_pos 1769 CRC32 0xae60fcbe 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 1769
#261216  8:27:18 server id 101  end_log_pos 1828 CRC32 0xde13cdaa 	Table_map: `app`.`parent` mapped to number 107
# at 1828
#261216  8:27:18 server id 101  end_log_pos 1871 CRC32 0xe99f7b2b 	Write_rows: table id 107 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAOwAAACQHAAAAAGsAAAAAAAMAA2FwcAAGcGFyZW50AAIDDwJQAAIBAQACA/z/AKrN
E94=
Zksiax5lAAAAKwAAAE8HAAAAAGsAAAAAABEAAgAC/wADAAAAAnAzK3uf6Q==
'/*!*/;
# at 1871
#261216  8:27:18 server id 101  end_log_pos 1902 CRC32 0x7c4623ac 	Xid = 38
COMMIT/*!*/;
# at 1902
# at 1981
#261216  8:27:18 server id 101  end_log_pos 2054 CRC32 0x08876eac 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 2054
#261216  8:27:18 server id 101  end_log_pos 2105 CRC32 0x58817335 	Table_map: `app`.`child` mapped to number 110
# at 2105
#261216  8:27:18 server id 101  end_log_pos 2149 CRC32 0xaf5919e4 	Write_rows: table id 110 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAMwAAADkIAAAAAG4AAAAAAAMAA2FwcAAFY2hpbGQAAgMDAAIBAQA1c4FY
Zksiax5lAAAALAAAAGUIAAAAAG4AAAAAABEAAgAC/wABAAAAAwAAAOQZWa8=
'/*!*/;
# at 2149
#261216  8:27:18 server id 101  end_log_pos 2180 CRC32 0x4a054c57 	Xid = 39
COMMIT/*!*/;
# at 2180
# at 2259
#261216  8:27:18 server id 101  end_log_pos 2341 CRC32 0x28739a56 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 2341
#261216  8:27:18 server id 101  end_log_pos 2400 CRC32 0x4b258460 	Table_map: `app`.`parent` mapped to number 107
# at 2400
#261216  8:27:18 server id 101  end_log_pos 2453 CRC32 0xe1fae3a5 	Update_rows: table id 107 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAOwAAAGAJAAAAAGsAAAAAAAMAA2FwcAAGcGFyZW50AAIDDwJQAAIBAQACA/z/AGCE
JUs=
Zksiax9lAAAANQAAAJUJAAAAAGsAAAAAABEAAgAC//8AAwAAAAJwMwADAAAAA3AzeKXj+uE=
'/*!*/;
# at 2453
#261216  8:27:18 server id 101  end_log_pos 2484 CRC32 0xe565c3ca 	Xid = 40
COMMIT/*!*/;
# at 2484
# at 2563
#261216  8:27:18 server id 101  end_log_pos 2643 CRC32 0x4ce391dc 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 2643
#261216  8:27:18 server id 101  end_log_pos 2691 CRC32 0xac31631d 	Table_map: `app`.`t1` mapped to number 111
# at 2691
#261216  8:27:18 server id 101  end_log_pos 2742 CRC32 0x24467142 	Table_map: `app`.`audit` mapped to number 112
# at 2742
#261216  8:27:18 server id 101  end_log_pos 2796 CRC32 0x10ffb06e 	Update_rows: table id 111 flags: USE_SQL_FOREIGN_KEY_F
# at 2796
#261216  8:27:18 server id 101  end_log_pos 2840 CRC32 0xe25dd2af 	Write_rows: table id 112 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAMAAAAIMKAAAAAG8AAAAAAAEAA2FwcAACdDEAAgMDAAIBAQAdYzGs
ZksiaxNlAAAAMwAAALYKAAAAAHAAAAAAAAEAA2FwcAAFYXVkaXQAAgMDAAIBAQBCcUYk
Zksiax9lAAAANgAAAOwKAAAAAG8AAAAAABAAAgAC//8AAQAAAAoAAAAAAQAAAAsAAABusP8Q
Zksiax5lAAAALAAAABgLAAAAAHAAAAAAABEAAgAC/wABAAAAAQAAAK/SXeI=
'/*!*/;
# at 2840
#261216  8:27:18 server id 101  end_log_pos 2871 CRC32 0xb681bc26 	Xid = 41
COMMIT/*!*/;
# at 2871
# at 2950
#261216  8:27:18 server id 101  end_log_pos 3021 CRC32 0xb19ed9b7 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 3021
#261216  8:27:18 server id 101  end_log_pos 3072 CRC32 0xff034a0e 	Table_map: `other`.`skip` mapped to number 109
# at 3072
#261216  8:27:18 server id 101  end_log_pos 3112 CRC32 0xc337b8f7 	Write_rows: table id 109 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAMwAAAAAMAAAAAG0AAAAAAAEABW90aGVyAARza2lwAAEDAAABAQAOSgP/
Zksiax5lAAAAKAAAACgMAAAAAG0AAAAAABEAAgAB/wADAAAA97g3ww==
'/*!*/;
# at 3112
#261216  8:27:18 server id 101  end_log_pos 3143 CRC32 0x63b80e46 	Xid = 43
COMMIT/*!*/;
# at 3143
# at 3220
#261216  8:27:18 server id 101  end_log_pos 3376 CRC32 0xedd95bbf 	Query	thread_id=12	exec_time=0	error_code=0	Xid = 44
SET TIMESTAMP=1797409638/*!*/;
/*!80013 SET @@session.sql_require_primary_key=0*//*!*/;
CREATE TABLE app.newt (id INT PRIMARY KEY)         -- DDL: never replayed
/*!*/;
# at 3376
# at 3455
#261216  8:27:18 server id 101  end_log_pos 3526 CRC32 0x63ffc91a 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 3526
#261216  8:27:18 server id 101  end_log_pos 3575 CRC32 0xb2ac742d 	Table_map: `app`.`newt` mapped to number 113
# at 3575
#261216  8:27:18 server id 101  end_log_pos 3615 CRC32 0xb0095aaa 	Write_rows: table id 113 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAMQAAAPcNAAAAAHEAAAAAAAEAA2FwcAAEbmV3dAABAwAAAQEALXSssg==
Zksiax5lAAAAKAAAAB8OAAAAAHEAAAAAABEAAgAB/wABAAAAqloJsA==
'/*!*/;
# at 3615
#261216  8:27:18 server id 101  end_log_pos 3646 CRC32 0x81b2fe8f 	Xid = 45
COMMIT/*!*/;
# at 3646
# at 3725
#261216  8:27:18 server id 101  end_log_pos 3796 CRC32 0xf987d1d5 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 3796
#261216  8:27:18 server id 101  end_log_pos 3850 CRC32 0xe3882ae3 	Table_map: `app`.`a` mapped to number 105
# at 3850
#261216  8:27:18 server id 101  end_log_pos 3893 CRC32 0xa192d09d 	Delete_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAAAoPAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wDjKojj
ZksiayBlAAAAKwAAADUPAAAAAGkAAAAAABEAAgAC/wAFAAAAAmE1ndCSoQ==
'/*!*/;
# at 3893
#261216  8:27:18 server id 101  end_log_pos 3924 CRC32 0x8c41755b 	Xid = 46
COMMIT/*!*/;
# at 3924
# at 4003
#261216  8:27:18 server id 101  end_log_pos 4074 CRC32 0xa1407430 	Query	thread_id=12	exec_time=0	error_code=0
SET TIMESTAMP=1797409638/*!*/;
BEGIN
/*!*/;
# at 4074
#261216  8:27:18 server id 101  end_log_pos 4128 CRC32 0xec96e683 	Table_map: `app`.`a` mapped to number 105
# at 4128
#261216  8:27:18 server id 101  end_log_pos 4171 CRC32 0x3895af2c 	Delete_rows: table id 105 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAANgAAACAQAAAAAGkAAAAAAAEAA2FwcAABYQACAw8CUAACAQEAAgP8/wCD5pbs
ZksiayBlAAAAKwAAAEsQAAAAAGkAAAAAABEAAgAC/wAGAAAAAmE2LK+VOA==
'/*!*/;
# at 4171
#261216  8:27:18 server id 101  end_log_pos 4230 CRC32 0x57ca9a27 	Table_map: `app`.`parent` mapped to number 107
# at 4230
#261216  8:27:18 server id 101  end_log_pos 4273 CRC32 0xfd74bf20 	Write_rows: table id 107 flags: STMT_END_F USE_SQL_FOREIGN_KEY_F

BINLOG '
ZksiaxNlAAAAOwAAAIYQAAAAAGsAAAAAAAMAA2FwcAAGcGFyZW50AAIDDwJQAAIBAQACA/z/ACea
ylc=
Zksiax5lAAAAKwAAALEQAAAAAGsAAAAAABEAAgAC/wAEAAAAAnA0IL90/Q==
'/*!*/;
# at 4273
#261216  8:27:18 server id 101  end_log_pos 4304 CRC32 0xecd84554 	Xid = 48
COMMIT/*!*/;
DELIMITER ;
# End of log file
/*!50003 SET COMPLETION_TYPE=@OLD_COMPLETION_TYPE*/;
/*!50530 SET @@SESSION.PSEUDO_SLAVE_MODE=0*/;
