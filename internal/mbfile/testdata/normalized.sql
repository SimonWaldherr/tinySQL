-- sqlite3 normalized.mbtiles < normalized.sql
PRAGMA page_size=512;
CREATE TABLE images (tile_id TEXT UNIQUE, quality REAL, tile_data BLOB);
CREATE TABLE map (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, grid_id TEXT, tile_id TEXT);
CREATE UNIQUE INDEX "coords, unique" ON "map" ("tile_column" DESC, "zoom_level" ASC, "tile_row");
CREATE VIEW tiles AS SELECT zoom_level,tile_column,tile_row,tile_data FROM map JOIN images USING(tile_id);
INSERT INTO images VALUES('shared',0.5,X'00FF'),('rare',NULL,zeroblob(1025));
WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<255)
INSERT INTO map SELECT 4,i/16,i%16,NULL,CASE WHEN i=255 THEN 'rare' ELSE 'shared' END FROM n;
