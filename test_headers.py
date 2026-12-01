"""Unit tests for header cleaning. Run: python -m unittest -v"""
import unittest

from cms_pipeline import clean_header, clean_headers


class CleanHeaderTests(unittest.TestCase):
    def test_spec_example(self):
        self.assertEqual(clean_header("Patients' rating of the facility linear mean score"),
                         "patients_rating_of_the_facility_linear_mean_score")

    def test_curly_apostrophe(self):
        self.assertEqual(clean_header("Patients’ rating"), "patients_rating")
        self.assertEqual(clean_header("‘Quoted’ name"), "quoted_name")

    def test_symbols(self):
        self.assertEqual(clean_header("Percent (%) of Patients"), "percent_of_patients")
        self.assertEqual(clean_header("Address/City"), "address_city")
        self.assertEqual(clean_header("Score - Lower Estimate"), "score_lower_estimate")
        self.assertEqual(clean_header("Footnote #1"), "footnote_1")

    def test_repeated_and_edge_underscores(self):
        self.assertEqual(clean_header("  __Facility   ID__  "), "facility_id")
        self.assertEqual(clean_header("(Measure) Name."), "measure_name")

    def test_already_clean(self):
        self.assertEqual(clean_header("facility_id"), "facility_id")

    def test_non_ascii(self):
        self.assertEqual(clean_header("Café Score"), "caf_score")

    def test_blank_and_duplicate_columns(self):
        self.assertEqual(clean_headers(["Facility ID", "Facility-ID", "", "%"]),
                         ["facility_id", "facility_id_2", "column_3", "column_4"])


if __name__ == "__main__":
    unittest.main()
