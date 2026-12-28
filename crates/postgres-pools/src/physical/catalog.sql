-- Page the original OID range, or look up a single qualified name when
-- revalidating before/after the swap. A new index can be smaller than the floor.
SELECT idx.oid::bigint, pg_relation_filenode(idx.oid)::bigint, t.oid::bigint,
       format('%I.%I', n.nspname, idx.relname), pg_get_indexdef(idx.oid),
       ARRAY(SELECT c.oid::bigint FROM pg_constraint c WHERE c.conindid = idx.oid ORDER BY c.oid),
       pg_relation_size(idx.oid),
       COALESCE((SELECT option_value::int FROM pg_options_to_table(idx.reloptions)
                 WHERE option_name = 'fillfactor'), 90),
       NOT EXISTS (SELECT FROM pg_index sibling WHERE sibling.indrelid = t.oid
                   AND NOT (sibling.indisvalid AND sibling.indisready AND sibling.indislive))
FROM pg_index i
JOIN pg_class idx ON idx.oid = i.indexrelid
JOIN pg_class t ON t.oid = i.indrelid
JOIN pg_namespace n ON n.oid = idx.relnamespace AND n.oid = t.relnamespace
JOIN pg_am am ON am.oid = idx.relam
WHERE n.nspname = 'public' AND am.amname = 'btree'
  AND t.relkind = 'r' AND idx.relkind = 'i' AND NOT t.relispartition
  AND t.relpersistence = 'p' AND t.reltablespace = 0 AND idx.reltablespace = 0
  AND t.relowner = current_user::regrole AND idx.relowner = t.relowner
  AND NOT i.indisexclusion
  AND CASE WHEN $3::text IS NULL THEN
          idx.oid::bigint > $1 AND idx.oid::bigint <= $2 AND pg_relation_size(idx.oid) >= $4
      ELSE idx.oid = to_regclass($3) END
ORDER BY idx.oid
LIMIT 256
