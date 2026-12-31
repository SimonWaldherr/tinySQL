-- sqlite3 flat.mbtiles < flat.sql
PRAGMA page_size=512;
PRAGMA application_id=1234;
PRAGMA user_version=9;
CREATE TABLE metadata ("value" text, "name" text PRIMARY KEY) WITHOUT ROWID;
INSERT INTO metadata VALUES('png','format');
CREATE TABLE "tiles" (
  tile_data BLOB NOT NULL,
  [tile_row] INTEGER,
  tile_column INTEGER,
  zoom_level INTEGER,
  note TEXT DEFAULT 'x,y',
  CONSTRAINT coordinate PRIMARY KEY (zoom_level, tile_row DESC, tile_column)
) WITHOUT ROWID;
WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<98)
INSERT INTO tiles(tile_data,tile_row,tile_column,zoom_level)
  SELECT CAST(printf('%04d',i) AS BLOB),i%10,i/10,4 FROM n;
INSERT INTO tiles VALUES(zeroblob(4609),9,9,4,'overflow');
INSERT INTO tiles VALUES(X'FF',0,0,0,'root');

CREATE TABLE "places, ""old""" (
  name VARCHAR(25) NOT NULL,
  fid INTEGER PRIMARY KEY,
  x REAL,
  y DOUBLE PRECISION,
  rank INT,
  geo BLOB
);
INSERT INTO "places, ""old""" VALUES('Wien',-19,4,0.5,-4611686018427387907,X'');
ALTER TABLE "places, ""old""" ADD COLUMN suffix TEXT DEFAULT 'O''Hare';
ALTER TABLE "places, ""old""" ADD COLUMN flags INTEGER DEFAULT -1;
ALTER TABLE "places, ""old""" ADD COLUMN new_field TEXT;
