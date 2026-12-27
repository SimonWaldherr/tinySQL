-- Toy embeddings let us inspect the ranking without an embedding service.
CREATE TABLE chunks (
    id INT PRIMARY KEY, collection TEXT, title TEXT, embedding VECTOR
);
INSERT INTO chunks VALUES
    (1, 'drafts', 'Unpublished route', '[1,0,0]'),
    (2, 'guide', 'Rail connections', '[0,1,0]'),
    (3, 'guide', 'Trail map', '[0.9,0.1,0]'),
    (4, 'guide', 'Trail markers', '[0.8,0.2,0]');

-- The closest vector belongs to drafts. Select the collection before taking
-- the two nearest neighbors so both results come from the guide.
SELECT _vec_rank AS hit_rank, id, title
FROM VEC_SEARCH_FILTERED(
    'chunks', 'embedding', '[1,0,0]', 2,
    '{"pre_filter":{"equals":{"collection":"guide"}}}'
)
ORDER BY _vec_rank;
