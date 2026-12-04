import os

import numpy as np
import pytest

from src.config.enums import OCRStatus
from src.stats.ocr import MAX_OCR_IMAGE_DIMENSION, OCR, _downscale_if_needed, init_ocr_worker, ocr_message_worker


class TestDownscaleIfNeeded:
    @pytest.mark.parametrize(
        ("height", "width", "expected_max_dim"),
        [
            pytest.param(800, 1200, 1200, id="already_within_limit"),
            pytest.param(1600, 900, 1600, id="exact_limit"),
            pytest.param(3200, 1600, MAX_OCR_IMAGE_DIMENSION, id="tall_image_scaled"),
            pytest.param(1200, 2400, MAX_OCR_IMAGE_DIMENSION, id="wide_image_scaled"),
        ],
    )
    def test_downscale_preserves_limit(self, height, width, expected_max_dim):
        img = np.zeros((height, width, 3), dtype=np.uint8)
        resized = _downscale_if_needed(img)
        assert max(resized.shape[:2]) == expected_max_dim


class TestOCR:
    def test_missing_file_returns_missing_status(self, tmp_path):
        text, status = OCR.extract_text_with_status(tmp_path / "does_not_exist.jpg")
        assert text == ""
        assert status == OCRStatus.MISSING

    def test_unreadable_file_returns_error_status(self, tmp_path, monkeypatch):
        img_path = tmp_path / "corrupt.jpg"
        img_path.write_bytes(b"not-an-image")
        monkeypatch.setattr("src.stats.ocr.cv2.imread", lambda _: None)

        text, status = OCR.extract_text_with_status(img_path)
        assert text == ""
        assert status == OCRStatus.ERROR

    def test_tesseract_exception_returns_error_status(self, tmp_path, monkeypatch):
        img_path = tmp_path / "bad.jpg"
        img_path.write_bytes(b"fake")
        monkeypatch.setattr("src.stats.ocr.cv2.imread", lambda _: np.zeros((10, 10, 3), dtype=np.uint8))
        monkeypatch.setattr("src.stats.ocr.pytesseract.image_to_string", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))

        text, status = OCR.extract_text_with_status(img_path)
        assert text == ""
        assert status == OCRStatus.ERROR

    @pytest.mark.parametrize(
        ("raw_ocr", "expected_text"),
        [
            pytest.param("  hello\n\nworld\t!  ", "hello world !", id="normalizes_whitespace"),
            pytest.param("   \n\t  ", "", id="empty_ocr_still_done"),
        ],
    )
    def test_extract_text_with_status_done(self, tmp_path, monkeypatch, raw_ocr, expected_text):
        img_path = tmp_path / "ok.jpg"
        img_path.write_bytes(b"fake")
        monkeypatch.setattr("src.stats.ocr.cv2.imread", lambda _: np.zeros((20, 20, 3), dtype=np.uint8))
        monkeypatch.setattr("src.stats.ocr.pytesseract.image_to_string", lambda *a, **kw: raw_ocr)

        text, status = OCR.extract_text_with_status(img_path)
        assert text == expected_text
        assert status == OCRStatus.DONE
        assert os.environ.get("OMP_THREAD_LIMIT") == "1"

    def test_extract_text_from_image_compat_wrapper(self, tmp_path, monkeypatch):
        img_path = tmp_path / "ok.jpg"
        img_path.write_bytes(b"fake")
        monkeypatch.setattr("src.stats.ocr.cv2.imread", lambda _: np.zeros((20, 20, 3), dtype=np.uint8))
        monkeypatch.setattr("src.stats.ocr.pytesseract.image_to_string", lambda *a, **kw: "żółć")

        assert OCR.extract_text_from_image(img_path) == "żółć"


def test_worker_helpers(tmp_path, monkeypatch):
    monkeypatch.delenv("OMP_THREAD_LIMIT", raising=False)
    init_ocr_worker()
    assert os.environ["OMP_THREAD_LIMIT"] == "1"

    img_path = tmp_path / "worker.jpg"
    img_path.write_bytes(b"fake")
    monkeypatch.setattr("src.stats.ocr.OCR.extract_text_with_status", lambda p: ("text", OCRStatus.DONE))
    assert ocr_message_worker((42, str(img_path))) == ("text", OCRStatus.DONE.value, 42)
