
from pathlib import Path

from metaflow.infrastructure.storage.local_storage import LocalStorage
from metaflow.pipeline.extraction.connectors.local_file import LocalFileExtractor
from metaflow.pipeline.extraction.manager import ExtractionManager
from metaflow.pipeline.extraction.models import ExtractionRequest


def main():

    storage = LocalStorage("data/landing")

    sources = [
        {
            "name": "salesforce",
            "path": "data/source_simulator/salesforce/companies.jsonl",
        },
        {
            "name": "hubspot",
            "path": "data/source_simulator/hubspot/companies.jsonl",
        },
    ]

    for source in sources:

        extractor = LocalFileExtractor()

        manager = ExtractionManager(
            extractor=extractor,
            storage=storage,
        )

        request = ExtractionRequest(
            source_name=source["name"],
            entity_name="companies",
            source_path=Path(source["path"]),
        )

        manifest = manager.run(request)

        print(f"\nExtraction completed: {manifest.source_name}")
        print(f"Batch ID: {manifest.batch_id}")
        print(f"Records: {manifest.record_count}")
        print(f"Checksum: {manifest.checksum}")
        print(f"File: {manifest.file_uri}")

if __name__ == "__main__":
    main()