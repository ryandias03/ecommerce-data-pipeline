"""Gera um CSV de pedidos de e-commerce para uma data específica.

Os dados são propositalmente "sujos" (duplicatas, valores nulos/negativos)
para que a etapa de limpeza em SQL (stg_sales_clean) tenha o que fazer.
A geração é determinística por data (seed = data), garantindo que reruns
e backfills da mesma data produzam o mesmo arquivo (idempotência).
"""
from __future__ import annotations

import argparse
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

CATEGORIES = {
    "Eletrônicos": ["Fone de Ouvido", "Smartwatch", "Caixa de Som", "Carregador Portátil", "Mouse Gamer"],
    "Casa": ["Panela Elétrica", "Luminária LED", "Jogo de Toalhas", "Organizador Multiuso"],
    "Moda": ["Tênis Casual", "Mochila", "Óculos de Sol", "Camiseta Estampada"],
    "Livros": ["Livro de Ficção", "Livro Técnico", "Agenda 2026"],
    "Beleza": ["Kit Skincare", "Perfume", "Secador de Cabelo"],
}

PAYMENT_METHODS = ["cartao_credito", "cartao_debito", "pix", "boleto"]


def _build_product_catalog() -> list[dict]:
    catalog = []
    product_id = 1000
    for category, products in CATEGORIES.items():
        for name in products:
            product_id += 1
            catalog.append(
                {
                    "product_id": product_id,
                    "product_name": name,
                    "category": category,
                    "base_price": round(random.uniform(29.9, 899.9), 2),
                }
            )
    return catalog


def generate_orders_for_date(target_date: date, num_orders: int = 500) -> pd.DataFrame:
    seed = int(target_date.strftime("%Y%m%d"))
    random.seed(seed)
    fake = Faker("pt_BR")
    Faker.seed(seed)

    catalog = _build_product_catalog()
    rows = []

    for i in range(num_orders):
        product = random.choice(catalog)
        quantity = random.randint(1, 5)
        unit_price = product["base_price"]
        discount_pct = random.choice([0, 0, 0, 5, 10, 15, 20])
        order_ts = datetime.combine(target_date, datetime.min.time()) + timedelta(
            seconds=random.randint(0, 86399)
        )

        rows.append(
            {
                "order_id": f"{target_date.isoformat()}-{i:05d}",
                "order_timestamp": order_ts.isoformat(),
                "customer_id": fake.uuid4(),
                "customer_state": fake.estado_sigla(),
                "product_id": product["product_id"],
                "product_name": product["product_name"],
                "category": product["category"],
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_pct": discount_pct,
                "payment_method": random.choice(PAYMENT_METHODS),
            }
        )

    df = pd.DataFrame(rows)

    # injeta duplicatas (~4%) simulando reenvio/erro de coleta
    dup_frac = 0.04
    duplicates = df.sample(frac=dup_frac, random_state=seed)
    df = pd.concat([df, duplicates], ignore_index=True)

    # injeta registros inválidos (~3%): quantidade/preço negativos ou customer_id nulo
    n_invalid = max(1, int(len(df) * 0.03))
    invalid_idx = df.sample(n=n_invalid, random_state=seed + 1).index
    for idx in invalid_idx:
        choice = random.choice(["negative_qty", "negative_price", "null_customer"])
        if choice == "negative_qty":
            df.loc[idx, "quantity"] = -df.loc[idx, "quantity"]
        elif choice == "negative_price":
            df.loc[idx, "unit_price"] = -abs(df.loc[idx, "unit_price"])
        else:
            df.loc[idx, "customer_id"] = None

    # embaralha a ordem das linhas
    df = df.sample(frac=1.0, random_state=seed).reset_index(drop=True)
    df["ingestion_date"] = target_date.isoformat()
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera dados fake de vendas de e-commerce")
    parser.add_argument("--date", required=True, help="Data no formato YYYY-MM-DD")
    parser.add_argument("--output-dir", required=True, help="Diretório de saída do CSV")
    parser.add_argument("--num-orders", type=int, default=500)
    args = parser.parse_args()

    target_date = date.fromisoformat(args.date)
    df = generate_orders_for_date(target_date, num_orders=args.num_orders)

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"sales_{target_date.isoformat()}.csv"
    df.to_csv(output_path, index=False)
    print(f"Gerado {len(df)} pedidos em {output_path}")


if __name__ == "__main__":
    main()
