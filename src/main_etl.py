import argparse

from src.config.enums import OCRStatus
from src.stats.chat_etl import ChatETL

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download and preprocess telegram chat messages and images.")
    parser.add_argument("--days", type=int, default=7, help="Specify the number of past days of chat messages that should be updated.")
    parser.add_argument("--bulk-ocr", action="store_true", help="Run bulk OCR on pending images after the regular ETL update.")
    parser.add_argument("--bulk-ocr-only", action="store_true", help="Run only the bulk OCR backfill without pulling Telegram messages.")
    parser.add_argument("--ocr-workers", type=int, default=2, help="Number of worker processes for bulk OCR (default: 2).")
    parser.add_argument("--ocr-batch-size", type=int, default=100, help="Images committed per checkpoint batch during bulk OCR.")
    parser.add_argument("--ocr-limit", type=int, default=None, help="Optional maximum number of images to process in this run.")
    parser.add_argument("--retry-ocr-errors", action="store_true", help="Also retry images previously marked as OCR error.")
    parser.add_argument("--retry-ocr-missing", action="store_true", help="Also retry images previously marked as missing.")
    args = parser.parse_args()

    retry_statuses = tuple(
        status
        for enabled, status in (
            (args.retry_ocr_errors, OCRStatus.ERROR.value),
            (args.retry_ocr_missing, OCRStatus.MISSING.value),
        )
        if enabled
    )

    chat_stats = ChatETL()
    if args.bulk_ocr_only:
        chat_stats.perform_bulk_ocr(
            batch_size=args.ocr_batch_size,
            workers=args.ocr_workers,
            limit=args.ocr_limit,
            retry_statuses=retry_statuses,
        )
    else:
        chat_stats.update(
            args.days,
            bulk_ocr=args.bulk_ocr,
            ocr_workers=args.ocr_workers,
            ocr_batch_size=args.ocr_batch_size,
            ocr_limit=args.ocr_limit,
            retry_statuses=retry_statuses,
        )
