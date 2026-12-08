from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import kagglehub


DATASET = "olistbr/brazilian-ecommerce"
FILENAMES = ("olist_customers_dataset.csv", "olist_orders_dataset.csv")
RAW_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    for filename in FILENAMES:
        destination = RAW_DIR / filename
        if destination.is_file():
            print(f"Датасет уже установлен: {destination}")
            continue

        downloaded = kagglehub.dataset_download(DATASET, path=filename)
        with TemporaryDirectory(dir=RAW_DIR) as temporary_dir:
            temporary_file = Path(temporary_dir) / filename
            copyfile(downloaded, temporary_file)
            temporary_file.replace(destination)
        print(f"Downloaded: {destination}")


if __name__ == "__main__":
    main()
