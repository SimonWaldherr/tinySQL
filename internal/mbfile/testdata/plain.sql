-- sqlite3 plain.mbtiles < plain.sql
PRAGMA page_size=512;
CREATE TABLE tiles (id INTEGER PRIMARY KEY, tile_column INT, tile_row INT, zoom_level INT, tile_data BLOB);
INSERT INTO tiles VALUES(21,1,1,2,X'FF'),(22,0,0,1,X'DD'),(23,0,0,1,X'EE');
CREATE UNIQUE INDEX partial ON tiles(zoom_level,tile_column,tile_row) WHERE zoom_level=1 AND id=22;
