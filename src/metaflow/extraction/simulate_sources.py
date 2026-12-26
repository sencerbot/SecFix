
import json
import random
from pathlib import Path

from datetime import datetime, timedelta, timezone


OUTPUT = Path("data/source_simulator")

random.seed(42)

companies = [
    {
        "id": "C001",
        "name": "Acme GmbH",
        "domain": "acme.de",
        "country": "Germany",
        "employees": 200,
    },
    {
        "id": "C002",
        "name": "TechNova Solutions",
        "domain": "technova.com",
        "country": "United States",
        "employees": 500,
    },
    {
        "id": "C003",
        "name": "BlueSky Technologies",
        "domain": "bluesky.io",
        "country": "India",
        "employees": 120,
    },
    {
        "id": "C004",
        "name": "DataSphere Ltd",
        "domain": "datasphere.co.uk",
        "country": "United Kingdom",
        "employees": 350,
    },
]


def timestamp(days_ago=0):
    value = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return value.isoformat()


def write_jsonl(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")


def generate_salesforce():
    records = []

    for company in companies:
        records.append({
            "Id": company["id"],
            "Name": company["name"],
            "Website": f"https://www.{company['domain']}/",
            "BillingCountry": company["country"],
            "NumberOfEmployees": str(company["employees"]),
            "LastModifiedDate": timestamp(
                random.randint(0, 30)
            ),
        })

    # Deliberately messy records
    records.extend([
        {
            "Id": "C001",
            "Name": " ACME GMBH ",
            "Website": "http://acme.de",
            "BillingCountry": "GERMANY",
            "NumberOfEmployees": "200",
            "LastModifiedDate": timestamp(2),
        },
        {
            "Id": "C005",
            "Name": "Future Systems",
            "Website": None,
            "BillingCountry": "DE",
            "NumberOfEmployees": "Unknown",
            "LastModifiedDate": timestamp(1),
        },
        {
            "Id": None,
            "Name": "Missing ID Company",
            "Website": "missingid.com",
            "BillingCountry": "India",
            "NumberOfEmployees": "100",
            "LastModifiedDate": timestamp(5),
        },
        {
            "Id": "C006",
            "Name": "  Quantum Labs  ",
            "Website": "https://www.quantum.io///",
            "BillingCountry": "US",
            "NumberOfEmployees": "200 employees",
            "LastModifiedDate": timestamp(3),
        },
    ])

    write_jsonl(
        OUTPUT / "salesforce" / "companies.jsonl",
        records,
    )


def generate_hubspot():
    records = []

    for company in companies:
        records.append({
            "hs_object_id": company["id"],
            "name": company["name"].upper(),
            "domain": company["domain"],
            "country": company["country"],
            "numberofemployees": company["employees"],
            "hs_lastmodifieddate": timestamp(
                random.randint(0, 30)
            ),
        })

    records.extend([
        {
            "hs_object_id": "H001",
            "name": "Acme GmbH",
            "domain": "www.acme.de",
            "country": "DE",
            "numberofemployees": 250,
            "hs_lastmodifieddate": timestamp(1),
        },
        {
            "hs_object_id": "H002",
            "name": "TechNova Solutions ",
            "domain": "https://technova.com",
            "country": "USA",
            "numberofemployees": "500",
            "hs_lastmodifieddate": timestamp(2),
        },
        {
            "hs_object_id": "H003",
            "name": "Unknown Corporation",
            "domain": None,
            "country": None,
            "numberofemployees": None,
            "hs_lastmodifieddate": timestamp(4),
        },
    ])

    write_jsonl(
        OUTPUT / "hubspot" / "companies.jsonl",
        records,
    )


if __name__ == "__main__":
    generate_salesforce()
    generate_hubspot()

    print("Source data generated successfully.")
