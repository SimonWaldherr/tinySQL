PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE tiles(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER,
    tile_data BLOB, PRIMARY KEY(zoom_level,tile_column,tile_row));
-- Put a zoom-7 tile every 641 rows. Zoom 4 is contiguous in reverse order.
WITH RECURSIVE n(i) AS (VALUES(255) UNION ALL SELECT i-1 FROM n WHERE i>0)
INSERT INTO tiles SELECT 4,i/16,i%16,zeroblob(96) FROM n;
WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<10502143)
INSERT INTO tiles SELECT CASE WHEN i%641=0 THEN 7 ELSE 12 END,
    CASE WHEN i%641=0 THEN i/641/128 ELSE (i-i/641-1)/4096 END,
    CASE WHEN i%641=0 THEN i/641%128 ELSE (i-i/641-1)%4096 END,
    zeroblob(96) FROM n;
-- Permute the coordinate order of zoom 6 to force rowid materialization.
WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<4095)
INSERT INTO tiles SELECT 6,(i*1543%4096)/64,i*1543%64,zeroblob(96) FROM n;
