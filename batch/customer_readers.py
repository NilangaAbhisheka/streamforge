import csv

from batch.customer_validators import normalize_email


def read_customers_from_csv(file_path):
    customers = []

    with open(file_path, newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)

        for row in reader:
            customer = {
                "customer_name": row.get("customer_name", "").strip(),
                "email": normalize_email(row.get("email")),
            }

            customers.append(customer)

    return customers
