import importlib
import unittest


class TestBatchImports(unittest.TestCase):
    def test_loader_and_dependency_imports(self):
        modules = [
            "batch.connection",
            "batch.customer_readers",
            "batch.customer_validators",
            "batch.order_readers",
            "batch.order_validators",
            "batch.load_customers",
            "batch.load_orders",
            "batch.load_fact_sales",
        ]

        for module_name in modules:
            with self.subTest(module=module_name):
                module = importlib.import_module(module_name)
                self.assertIsNotNone(module)


if __name__ == "__main__":
    unittest.main()
