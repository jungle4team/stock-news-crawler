import os
from unittest.mock import patch

from disclosure import documents
from tests.pipeline_case import CONTRACT, ROOT, PipelineCase


class DartCase(PipelineCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(os.environ, DART_ARCHIVE_STORAGE='local'))
        for file in ['disclosure/schema.sql', 'disclosure/documents.sql']:
            self.db.execute((ROOT / file).read_text())
        self.enterContext(patch.object(documents, 'ROOT', self.root))

    def filing(self, sample='dart_original'):
        case = self.samples[sample]
        doc = case['collected']['raw_ref']['document_id']
        body = case['request']['input']
        self.db.execute(
            """INSERT INTO disclosure.filings
            (source,filing_id,corp_code,corp_name,stock_code,market,report_name,
             receipt_date,source_url,raw_data)
            VALUES ('DART',%s,%s,%s,%s,'K',%s,%s,'test','{}')""",
            (
                doc,
                body['corp_code'],
                body['corp_name'],
                body['stock_code'],
                body['report_name'],
                body['receipt_date'],
            ),
        )
        relative = body['archive']['relative_path']
        return doc, self.root / 'data/dart' / relative, (CONTRACT / 'dart' / relative).read_bytes()
