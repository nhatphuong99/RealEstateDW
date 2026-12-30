"""
tests/test_captcha.py

Tests for detect_captcha().
"""

from crawler.web_crawler_core import detect_captcha, CAPTCHA_MARKERS


def test_captcha_page_is_detected():
    html = "<p>Tôi không phải người máy</p>"
    result = detect_captcha(html)
    assert result is True


def test_normal_page_is_not_detected():
    html = "<p>Đây là một trang bình thường</p>"
    result = detect_captcha(html)
    assert result is False


def test_uppercase_captcha_is_detected():
    html = "<p>TÔI KHÔNG PHẢI NGƯỜI MÁY</p>"
    result = detect_captcha(html)
    assert result is True


def test_every_marker_is_detected():
    for captcha in CAPTCHA_MARKERS:
        result  = detect_captcha(captcha)
        assert result is True
    
