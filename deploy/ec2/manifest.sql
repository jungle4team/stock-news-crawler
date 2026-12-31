-- Verify the current document plus every earlier immutable version.
COPY (SELECT file_path,size_bytes,sha256 FROM disclosure.documents
      WHERE source='DART' AND status='saved' ORDER BY file_path COLLATE "C") TO STDOUT;
SELECT to_regclass('pipeline.snapshots') IS NOT NULL AS has_snapshots
\gset
\if :has_snapshots
COPY (SELECT 'data/dart/' || (input#>>'{archive,relative_path}'),
             (input#>>'{archive,size_bytes}')::bigint, input#>>'{archive,sha256}'
      FROM pipeline.snapshots WHERE source='DART'
      ORDER BY document_id COLLATE "C", document_version) TO STDOUT;
\endif
