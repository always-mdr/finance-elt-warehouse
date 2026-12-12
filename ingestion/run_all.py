import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion import extract_fx_rates, extract_market_prices


def main() -> None:
    print("=== Starting Extract & Load (EL) Pipeline ===")
    market_summary = extract_market_prices.main()
    fx_summary = extract_fx_rates.main()
    print("=== EL Pipeline Complete ===")
    print(
        f"Summary -> market_prices: {market_summary['total_in_db']} rows | "
        f"fx_rates: {fx_summary['total_in_db']} rows"
    )


if __name__ == "__main__":
    main()
