from datetime import date

def parse_product_args(args):
    if args is None:
        raise ValueError("Нужен формат: 0 | Название | 2")

    parts = args.split("|")
    if len(parts) != 3:
        raise ValueError("Нужен формат: 0 | Название | 2")

    storage, name, quantity = [part.strip() for part in parts]

    if storage not in ["0", "1"]:
        raise ValueError("0 — Холодильник, 1 — Морозильник")

    if not name:
        raise ValueError("Название продукта не должно быть пустым")

    try:
        quantity = int(quantity)
    except ValueError:
        raise ValueError("Количество должно быть целым числом") from None

    if quantity <= 0:
        raise ValueError("Количество должно быть больше нуля")

    if quantity > 2_147_483_647:
        raise ValueError("Слишком большое количество")

    return int(storage), name, quantity

def parse_add_args(args):
    parts = [] if args is None else args.split("|")

    if len(parts) != 4:
        storage_id, name, quantity = parse_product_args(args)
        return storage_id, name, quantity, None
    storage_id, name, quantity = parse_product_args("|".join(parts[:3]))
    date_text = parts[3].strip()

    try:
        expires_at = date.fromisoformat(date_text)
    except ValueError:
        raise ValueError("Укажи срок годности в формате ГГГГ-ММ-ДД") from None

    return storage_id, name, quantity, expires_at