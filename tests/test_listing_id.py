"""
tests/test_listing_id.py

Tests for extract_listing_id_from_url().
"""

from parser.bronze_to_silver_core import extract_listing_id_from_url


def test_url_with_listing_id():
    url = "https://alonhadat.com.vn/ban-nha-quan-4-12345678.html"  # arrange
    result = extract_listing_id_from_url(url)                      # act
    assert result == 12345678                                      # assert


def test_url_without_listing_id():
    url = "https://alonhadat.com.vn/gioi-thieu.html"
    result = extract_listing_id_from_url(url)
    assert result is None