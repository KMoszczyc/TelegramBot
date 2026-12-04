import contextlib
import logging
import os
from pathlib import Path

import cv2
import pytesseract

from src.config.enums import OCRStatus
from src.config.paths import RUNTIME_ENV

if RUNTIME_ENV == "windows":
    pytesseract.pytesseract.tesseract_cmd = "C:/Program Files/Tesseract-OCR/tesseract.exe"

log = logging.getLogger(__name__)

MAX_OCR_IMAGE_DIMENSION = 1600
TESSERACT_CONFIG = r"-l pol+eng --oem 3"


def _downscale_if_needed(img, max_dimension: int = MAX_OCR_IMAGE_DIMENSION):
    """Resize oversized images down to max_dimension on their longest edge."""
    height, width = img.shape[:2]
    largest = max(height, width)
    if largest <= max_dimension:
        return img
    scale = max_dimension / largest
    new_size = (max(1, int(width * scale)), max(1, int(height * scale)))
    return cv2.resize(img, new_size, interpolation=cv2.INTER_AREA)


def init_ocr_worker() -> None:
    """Configure single-threaded OpenMP and low CPU priority in worker processes."""
    os.environ["OMP_THREAD_LIMIT"] = "1"
    if hasattr(os, "nice"):
        with contextlib.suppress(OSError):
            os.nice(10)


def ocr_message_worker(task: tuple[int, str]) -> tuple[str, str, int]:
    """Run OCR for a single (message_id, img_path) pair."""
    message_id, img_path = task
    text, status = OCR.extract_text_with_status(img_path)
    return text, status.value, message_id


class OCR:
    @staticmethod
    def extract_text_with_status(img_path: str | Path) -> tuple[str, OCRStatus]:
        """Extract normalized text and an explicit OCRStatus from an image file."""
        path_str = str(img_path)
        if not os.path.exists(path_str):
            return "", OCRStatus.MISSING
        try:
            os.environ["OMP_THREAD_LIMIT"] = "1"
            img = cv2.imread(path_str)
            if img is None:
                log.info(f"OCR could not decode image {path_str}")
                return "", OCRStatus.ERROR
            img = _downscale_if_needed(img)
            gray = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
            raw_text = pytesseract.image_to_string(gray, config=TESSERACT_CONFIG)
            cleaned_text = " ".join(raw_text.split())
            return cleaned_text, OCRStatus.DONE
        except Exception as e:
            log.info(f"OCR error on image {path_str}: {e}")
            return "", OCRStatus.ERROR

    @staticmethod
    def extract_text_from_image(img_path: str | Path) -> str:
        """Extract text from an image path, returning empty string when missing or unreadable."""
        text, _ = OCR.extract_text_with_status(img_path)
        return text
