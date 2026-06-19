import argparse
import sys
import traceback
from dataclasses import dataclass
from types import ModuleType

from config import validate_config
from pipelines import (
    bank_operations,
    cash_operations,
    cashins,
    contracts,
    cross_org_movements,
    equipment_balances,
    equipment_movements,
    equipment_requests,
    internal_movements,
    inventory_balances,
    inventory_prices,
    legal_persons,
    logistics,
    natural_persons,
    person_groups,
    price_types,
    producers,
    product_groups,
    products,
    purchases,
    return_reasons,
    rooms,
    sales_orders,
    sales_returns,
    services,
    stocktakings,
    supplier_returns,
    visits,
    warehouse_inputs,
    writeoffs,
)


@dataclass(frozen=True)
class Pipeline:
    name: str
    group: str
    module: ModuleType


PIPELINES = [
    Pipeline("products", "reference", products),
    Pipeline("product_groups", "reference", product_groups),
    Pipeline("price_types", "reference", price_types),
    Pipeline("inventory_prices", "reference", inventory_prices),
    Pipeline("producers", "reference", producers),
    Pipeline("services", "reference", services),
    Pipeline("return_reasons", "reference", return_reasons),
    Pipeline("legal_persons", "reference", legal_persons),
    Pipeline("natural_persons", "reference", natural_persons),
    Pipeline("person_groups", "reference", person_groups),
    Pipeline("rooms", "reference", rooms),
    Pipeline("equipment_balances", "reference", equipment_balances),
    Pipeline("sales_orders", "document", sales_orders),
    Pipeline("sales_returns", "document", sales_returns),
    Pipeline("logistics", "document", logistics),
    Pipeline("visits", "document", visits),
    Pipeline("warehouse_inputs", "document", warehouse_inputs),
    Pipeline("writeoffs", "document", writeoffs),
    Pipeline("stocktakings", "document", stocktakings),
    Pipeline("purchases", "document", purchases),
    Pipeline("inventory_balances", "document", inventory_balances),
    Pipeline("internal_movements", "document", internal_movements),
    Pipeline("cross_org_movements", "document", cross_org_movements),
    Pipeline("supplier_returns", "document", supplier_returns),
    Pipeline("cashins", "document", cashins),
    Pipeline("cash_operations", "document", cash_operations),
    Pipeline("bank_operations", "document", bank_operations),
    Pipeline("contracts", "document", contracts),
    Pipeline("equipment_movements", "document", equipment_movements),
    Pipeline("equipment_requests", "document", equipment_requests),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Smartup API -> Excel/PostgreSQL ETL")
    parser.add_argument("--list", action="store_true", help="Pipeline nomlarini ko'rsatadi")
    parser.add_argument("--only", nargs="+", default=[], help="Faqat berilgan pipeline'larni ishlatadi")
    parser.add_argument("--skip", nargs="+", default=[], help="Berilgan pipeline'larni o'tkazib yuboradi")
    parser.add_argument("--group", choices=["reference", "document"], help="Faqat bitta guruh")
    parser.add_argument("--fail-fast", action="store_true", help="Birinchi xatoda to'xtaydi")
    return parser.parse_args()


def select_pipelines(args: argparse.Namespace) -> list[Pipeline]:
    known = {pipeline.name for pipeline in PIPELINES}
    requested = set(args.only) | set(args.skip)
    unknown = requested - known
    if unknown:
        raise ValueError(f"Noma'lum pipeline: {', '.join(sorted(unknown))}")

    selected = PIPELINES
    if args.group:
        selected = [pipeline for pipeline in selected if pipeline.group == args.group]
    if args.only:
        selected = [pipeline for pipeline in selected if pipeline.name in args.only]
    if args.skip:
        selected = [pipeline for pipeline in selected if pipeline.name not in args.skip]
    return selected


def main() -> int:
    args = parse_args()
    if args.list:
        for pipeline in PIPELINES:
            print(f"{pipeline.name:28} {pipeline.group}")
        return 0

    validate_config()
    selected = select_pipelines(args)
    print(f"SMARTUP ETL: {len(selected)} ta pipeline boshlandi")

    succeeded: list[str] = []
    failed: list[tuple[str, str]] = []

    for position, pipeline in enumerate(selected, start=1):
        print(f"\n[{position}/{len(selected)}] {pipeline.name}")
        try:
            pipeline.module.run()
            succeeded.append(pipeline.name)
        except Exception as error:
            failed.append((pipeline.name, str(error)))
            print(f"[XATO] {pipeline.name}: {error}")
            traceback.print_exc()
            if args.fail_fast:
                break

    print("\nETL yakuni")
    print(f"  Muvaffaqiyatli: {len(succeeded)}")
    print(f"  Xatolar:        {len(failed)}")
    for name, error in failed:
        print(f"  - {name}: {error}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
