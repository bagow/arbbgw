#!/usr/bin/env python3
"""Mirror a read-only arb_watch session and notify this desktop on verified results."""
import argparse
from datetime import datetime
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from zoneinfo import ZoneInfo


def stamp(ms):
    return datetime.fromtimestamp(ms / 1000, ZoneInfo("Europe/Kyiv")).strftime("%d.%m.%Y %H:%M:%S")


def stamp_ms(ms):
    return f"{stamp(ms)}.{ms % 1000:03d}"


def save(path, text):
    temp = path.with_suffix(".new-" + path.suffix[1:])
    temp.write_text(text, encoding="utf-8")
    temp.replace(path)


def fetch(after):
    host = str(ipaddress.IPv4Address(os.environ["ARB_OBSERVER_HOST"]))
    cmd = ["ssh", "-F", str(Path.home() / ".ssh/config"), "-T", "-o", "BatchMode=yes",
           "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
           "-o", "ClearAllForwardings=yes", "-o", "ForwardAgent=no", "-o", "ConnectTimeout=10",
           "opc@" + host, f"cat /home/opc/cex-arb-observe-{int(after)}/reports/status.json"]
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, timeout=30)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        # Retry a timed-out report read once. Authentication and host key
        # errors must be surfaced on the first failure.
        if (isinstance(error, subprocess.CalledProcessError)
                and b"timed out" not in (error.stderr or b"").lower()):
            raise
        time.sleep(3)
        result = subprocess.run(cmd, check=True, capture_output=True, timeout=30)
    return json.loads(result.stdout)


def validate(s, after):
    book = s["ledger"]
    if s["after_id"] != after or s["profile_id"] != "real-default":
        raise ValueError("Wrong baseline or profile")
    if (not math.isfinite(book["net_usdt"]) or not 0 <= book["wins"] <= book["verified_count"]
            or book["wins"] and (book["first_win_id"] or 0) <= after):
        raise ValueError("Invalid live counts")
    goal = (book["wins"] >= 2 and book["clean"] and not book["unresolved_count"]
            and book["net_usdt"] > 1e-8)
    if s["goal_met"] is not goal:
        raise ValueError("Inconsistent goal")


CHECKS = {
    "book_freshness": "стакан устарел или не прошёл проверку",
    "book_skew": "время стаканов расходится",
    "kucoin_pro": "текущий стакан KuCoin получен вне потока Pro",
    "l2_entry_window": "спред на нужном объёме вне диапазона",
    "intra_spread": "широкий спред внутри биржи",
    "entry_budget": "недостаточно после расходов",
    "fee_freshness": "нет свежих данных о комиссии",
    "structural_regime": "фильтр устойчивости спреда",
    "l1_deviation": "мало отклонение от EMA",
    "ticker_freshness": "устарела котировка",
    "hard_stop_compatibility": "слишком близко к стопу",
    "funding_window": "время расчёта не подходит для входа",
    "funding_edge": "разница ставок в выбранном направлении ниже порога",
    "funding_basis": "разница цен между биржами выходит за предел",
    "funding_liquidation_budget": "фандинг не покрывает расходы на выход и цель прибыли",
    "ioc_funding_budget": "фандинга недостаточно при лимитных ценах",
    "funding_priority": "пара направлена на проверку фандинга",
    "lot_grid": "нет общего объёма с учётом шага лота",
    "entry_depth": "недостаточно глубины для входа",
    "unwind_depth": "недостаточно глубины для закрытия",
    "specification": "нет актуальных условий контракта",
    "actual_volume": "объём выходит за пределы допуска",
    "min_notional": "размер ордера ниже минимума",
    "specification_a": "нарушены условия контракта на первой бирже",
    "specification_b": "нарушены условия контракта на второй бирже",
    "ioc_price": "не удалось подобрать лимитную цену",
    "ioc_volume": "объём по лимитной цене вне допуска",
    "ioc_min_notional": "сумма по лимитной цене ниже минимума",
    "ioc_specification_a": "лимитная заявка не проходит условия первой биржи",
    "ioc_specification_b": "лимитная заявка не проходит условия второй биржи",
    "ioc_hard_stop": "лимит заявки слишком близок к стопу",
    "funding_unavailable": "неизвестно расписание фандинга",
    "funding_blackout": "близко время фандинга",
    "eligible": "снимок прошёл фильтры, требуется подтверждение",
    "ioc_entry_budget": "не хватает запаса при лимитной цене",
    "reserve_depth": "мало ликвидности",
}


MODEL = {
    "profile": "Профиль",
    "min_lot": "Профиль с меньшим лотом",
    "no_persistence": "Без фильтра устойчивости",
    "ema_next": "Базовая модель 0,05%",
    "tight_next": "Базовая модель 0,025%",
    "ema_next_converging": "Сужение 0,05%",
    "tight_next_converging": "Сужение 0,025%",
    "ema_next_recent": "История выхода 0,05%",
    "tight_next_recent": "История выхода 0,025%",
}


OUTCOME = {
    "TP": "цель",
    "HARD_STOP": "стоп",
    "TRAILING_STOP": "трейлинг-стоп",
    "TIME_STOP": "лимит времени",
    "NO_ENTRY_QUOTE": "нет двух обновлений за 250 мс",
    "ONE_SIDED": "доступна одна сторона",
    "NO_FILL": "недоступны обе стороны",
    "ENTRY_NOT_JOINT": "цены входа на весь объём видны только по отдельности",
    "NO_EXIT_QUOTE": "не подтверждены новые цены выхода",
    "EXIT_MISSED": "обе цены выхода ушли",
    "EXIT_ONE_SIDED": "доступна одна сторона выхода",
    "EXIT_NOT_JOINT": "цены выхода на весь объём видны только по отдельности",
    "MISSING_BOOKS": "нет оценки выхода более 750 мс",
    "L1_HARD_STOP": "стоп по лучшим ценам, стоимость выхода неизвестна",
    "L1_UNAVAILABLE": "не удалось проверить стоп по лучшим ценам",
    "NO_DEADLINE_QUOTE": "нет цены на момент выхода",
    "MISSING_CONFIG": "нет настроек профиля",
    "INVALID_DATA": "ошибка данных",
    "OVERLOAD": "пропуск записей",
}


ENTRY_STOP_NOTE = ("В новой версии для проверки стопа при входе берут меньшую из двух оценок "
                   "в процентах от номиналов бирж A и B.")


def stop_estimate(row):
    value = row.get("stop_net_pct")
    return f"{value:+.4f}" if type(value) in (float, int) and math.isfinite(value) else "—"


def profile_checks(reasons, counts):
    groups = ("above", "insufficient", "unknown")
    split = {reason: [counts.get(f"profile_l1/{group}/{reason}", 0) for group in groups]
             for reason, _ in reasons}
    # Older observers retained only marginal totals. Never infer their overlap.
    complete = any(n for _, n in reasons) and all(n == sum(split[reason]) for reason, n in reasons)
    header = "| Первое условие при проверке профиля | Снимков |"
    if complete:
        lines = ["Спред по лучшим ценам (L1) должен превышать порог с учётом затрат и запаса профиля. "
                 "Для сравнения нужны подтверждённая история спреда, свежие котировки "
                 "и актуальные комиссии обеих бирж.", "",
                 header + " L1 выше порога | L1 на пороге или ниже | Недостаточно данных |",
                 "|---|---:|---:|---:|---:|"]
    else:
        lines = [header, "|---|---:|"]
    for reason, n in sorted(reasons, key=lambda x: -x[1]):
        detail = "".join(f" {v} |" for v in split[reason]) if complete else ""
        lines.append(f"| {CHECKS.get(reason, reason)} | {n} |{detail}")
    if complete:
        totals = [sum(column) for column in zip(*split.values())]
        lines.append(f"| Всего | {sum(totals)} |" + "".join(f" {v} |" for v in totals))
    return lines


def stop_rejection_summary(analysis):
    rows = analysis.get("stop_rejections") or []
    if not rows:
        return []
    rejected = analysis["counts"]["profile/hard_stop_compatibility"]
    at_stop = sum(r["at_or_below_stop"] for r in rows)
    reserve = sum(r["reserve_only"] for r in rows)
    # The current profile can change between the last sample and this report.
    stop, floor = rows[0]["stop_pct"], rows[0]["floor_pct"]
    lines = ["### Отказы по стопу при входе", "",
             f"На {at_stop + reserve} из {rejected} снимков с отказом профиля по стопу "
             "подтверждён запас спреда на полном объёме (L2) и рассчитан выход. "
             f"На уровне стопа {stop:+.4f}% или ниже — {at_stop}. "
             f"Только в резерве на проскальзывание — {reserve}.", "",
             "Выход — оценка немедленного закрытия по худшим уровням с комиссиями. "
             f"{ENTRY_STOP_NOTE} Для допуска оценка должна быть строго выше {floor:+.4f}%. "
             "Счётчики включают повторы. Показано до 16 направлений с наименьшим расстоянием "
             "до границы допуска. Для каждого выбран ближайший снимок. "
             "Последний столбец показывает расчёт при тех же средних ценах входа и ширине "
             "ровно в один шаг на каждой бирже. Если даже эта оценка не проходит, "
             "одного улучшения глубины при этих ценах недостаточно.", "",
             "| Время по Киеву | Пара | Продажа → покупка | У стопа или ниже | Только резерв | "
             "Монет | Спред на объёме / порог, % | Выход, % | До границы, п. п. | По одному шагу, % |",
             "|---|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for row in sorted(rows, key=lambda r: r["shortfall_pp"])[:16]:
        one_tick = row.get("one_tick_net_pct")
        estimate = f"{one_tick:+.4f}" if one_tick is not None else "—"
        lines.append(f"| {stamp_ms(row['recorded_ms'])} | {row['pair']} | "
                     f"{row['direction'].replace('>', ' → ')} | "
                     f"{row['at_or_below_stop']} | {row['reserve_only']} | {row['quantity']:g} | "
                     f"{row['gross_pct']:.4f} / {row['required_pct']:.4f} | "
                     f"{stop_estimate(row)} | {row['shortfall_pp']:.4f} | {estimate} |")
    return lines + [""]


def lot_comparison(analysis, profile):
    results = {key.split("/", 1)[1]: n for key, n in analysis["counts"].items()
               if key.startswith("min_lot/") and n}
    trials = analysis.get("lot_trials", [])[:6]
    if not results and not trials:
        return []
    lines = ["### Проверка меньшего лота для EMA", "",
             "Наименьший допустимый лот проверяли на обычных снимках с устойчивой EMA, "
             "где лучшие цены покрывали расходы и запас профиля, а стандартный лот не прошёл "
             "проверку. Это отдельные снимки без подтверждения входа."]
    target, tolerance = profile.get("notional_usdt"), profile.get("volume_tolerance_pct")
    depth = profile.get("min_depth_percent")
    if target is not None and tolerance is not None:
        reserve = f" — {target * depth / 100:g} USDT" if depth is not None else ""
        lines.append(f"Цель на каждой бирже — {target:g} USDT с допуском ±{tolerance:g}%. "
                     f"Резерв глубины остался прежним{reserve}.")
    if results:
        total = sum(results.values())
        unavailable = results.pop("no_smaller_lot", 0)
        passed = results.pop("eligible", 0)
        lines += ["", f"Всего снимков — {total}. Без меньшего лота в пределах допуска — {unavailable}."]
        if total > unavailable:
            lines.append(f"Проверка меньшего лота пройдена в {passed} из {total - unavailable} случаев.")
        if results:
            lines.append("")
        for reason, n in sorted(results.items(), key=lambda item: -item[1]):
            lines.append(f"- {CHECKS.get(reason, reason)} — {n}")
    if trials:
        lines += ["", "Последний подходящий снимок по каждому из шести последних направлений. "
                  "Для меньшего лота указаны спред по средним ценам и оценка немедленного "
                  f"закрытия по худшим уровням с комиссиями. {ENTRY_STOP_NOTE}", "",
                  "| Время по Киеву | Пара | Продажа → покупка | Монет, стандарт → минимум | "
                  "Спред, % | Порог, % | Выход, % | Почему не подошёл обычный лот |",
                  "|---|---|---|---:|---:|---:|---:|---|"]
        for row in trials:
            reason = CHECKS.get(row["reason"], row["reason"])
            lines.append(f"| {stamp(row['recorded_ms'])} | {row['pair']} | "
                         f"{row['direction'].replace('>', ' → ')} | "
                         f"{row['default_quantity']:g} → {row['quantity']:g} | "
                         f"{row['gross_pct']:.4f} | {row['required_pct']:.4f} | {stop_estimate(row)} | {reason} |")
    return lines + [""]


def execution_spreads(trade):
    """Signed gaps per coin from the reconciled, quantity-weighted fill prices."""
    if (trade.get("verified") is not True or trade.get("balanced") is not True
            or trade.get("status") != "CLOSED" or trade.get("accounting_status") != "VERIFIED"):
        return None
    venues = trade.get("exchange_a"), trade.get("exchange_b")
    if not all(isinstance(v, str) and v for v in venues) or venues[0] == venues[1]:
        return None
    quantities = [trade.get(key) for key in
                  ("opened_qty_a", "opened_qty_b", "closed_qty_a", "closed_qty_b")]
    prices = [trade.get(key) for key in
              ("entry_price_a", "entry_price_b", "exit_price_a", "exit_price_b")]
    amounts = [trade.get(key) for key in
               ("gross_pnl", "commission_cost", "funding_cost", "net_usdt")]
    if (not all(type(v) in (float, int) and math.isfinite(v) for v in quantities + prices + amounts)
            or min(quantities + prices) <= 0):
        return None
    qty = quantities[0]
    if not all(math.isclose(qty, q, rel_tol=1e-12) for q in quantities):
        return None
    gross, fees, funding, net = amounts
    entry_a, entry_b, exit_a, exit_b = prices
    # Old summaries lack the side. Use them only if the reconciled gross
    # uniquely determines it. Do not assume the higher fill was the short.
    if "short_leg" not in trade and abs(gross) <= 1e-9:
        return None
    matches = []
    for leg, (short, long) in (("A", venues), ("B", venues[::-1])):
        if "short_leg" in trade and trade["short_leg"] != leg:
            continue
        entry = entry_a - entry_b if leg == "A" else entry_b - entry_a
        exit_gap = exit_a - exit_b if leg == "A" else exit_b - exit_a
        breakeven = entry - (fees + funding) / qty
        if (math.isclose((entry - exit_gap) * qty, gross, rel_tol=1e-10, abs_tol=1e-9)
                and math.isclose((breakeven - exit_gap) * qty, net, rel_tol=1e-10, abs_tol=1e-9)):
            matches.append((short, long, qty, entry, exit_gap, breakeven))
    return matches[0] if len(matches) == 1 else None


def execution_legs(gaps):
    """Split the reconciled gross amount. Quote changes are descriptive only."""
    rows = []
    for t, (short, _, qty, *_) in gaps:
        marks = t.get("exit_signal", {}).get("exit_marks", {})
        runs, polls = marks.get("l2_price_runs"), marks.get("l2_polls")
        changes = [marks.get("l2_worst_changes_" + leg) for leg in "ab"]
        valid = (type(runs) is int and type(polls) is int and 0 < runs <= polls < 2**64
                 and all(type(n) is int and 0 <= n < runs for n in changes))
        pair = []
        amounts = []
        for leg, count in zip("ab", changes):
            venue = t["exchange_" + leg]
            sell = venue == short
            start, end = t["entry_price_" + leg], t["exit_price_" + leg]
            amount = (start - end if sell else end - start) * qty
            amounts.append(amount)
            pair.append(f"| {t['id']} | {venue} | {'шорт' if sell else 'лонг'} | {start:.10g} | "
                        f"{end:.10g} | {amount or 0:+.8f} | {count if valid else '—'} |")
        if math.isclose(sum(amounts), t["gross_pnl"], rel_tol=1e-10, abs_tol=1e-9):
            rows.extend(pair)
    if not rows:
        return []
    return ["", "### Вклад каждой биржи в движение спреда", "",
            "Результат по ценам исполнения до комиссий и фандинга. Для шорта считаем падение "
            "цены, для лонга — рост. Умножаем разницу на число монет. "
            "Последняя колонка показывает, сколько раз менялась худшая цена закрытия всего объёма "
            "между наблюдениями стакана. Прочерк означает отсутствие данных.", "",
            "| № | Биржа | Сторона | Вход | Выход | До затрат, USDT | Изменений цены закрытия |",
            "|---|---|---|---:|---:|---:|---:|", *rows]


def finite_number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def exit_stress_pct(check, kind, short, exits):
    """Equal target sizes cancel. Use only fees and entry prices from this check."""
    fees = check.get("fee_rates")
    valuation = check.get(kind)
    prices = valuation.get("prices") if isinstance(valuation, dict) else None
    if (short not in ("A", "B") or len(exits) != 2
            or not isinstance(fees, list) or len(fees) != 2
            or not all(finite_number(v) and 0 <= v <= .01 for v in fees)
            or not isinstance(prices, list) or len(prices) != 2
            or not all(finite_number(v) and v > 0 for v in [*prices, *exits])):
        return None
    a, b = prices
    x, y = exits
    sell, buy, buyback, resale = (a, b, x, y) if short == "A" else (b, a, y, x)
    if buyback < sell or resale > buy:
        return None  # The entry and exit sides of the same snapshot cannot cross.
    gross = (sell - buyback) + (resale - buy)
    net = gross - (a * fees[0] + b * fees[1] + x * fees[0] + y * fees[1])
    marks = [net / p * 100 for p in prices]
    return min(marks) if all(map(math.isfinite, marks)) else None


def entry_exit_depth(checked):
    rows = []
    stress = []
    for t in checked:
        depth = t["entry_check"].get("exit_depth")
        short = t.get("short_leg")
        if not isinstance(depth, list) or len(depth) != 2 or short not in ("A", "B"):
            continue
        legs = []
        for leg, book in zip("AB", depth):
            venue = t.get("exchange_" + leg.lower())
            if not isinstance(venue, str) or not re.fullmatch(r"[a-z0-9]{1,16}", venue):
                continue
            buy = leg == short
            action = "покупка" if buy else "продажа"
            prefix = f"| {t['id']} | {venue} | {action} |"
            if book is None:
                rows.append(prefix + " — | — | — | — | — |")
                continue
            if not isinstance(book, dict) or "after_best_price" not in book:
                continue
            best, qty = book.get("best_price"), book.get("best_qty")
            worst, after = book.get("worst_price"), book["after_best_price"]
            values = (best, qty, worst) if after is None else (best, qty, worst, after)
            if not all(finite_number(v) and v > 0 for v in values):
                continue
            if (buy and best > worst) or (not buy and best < worst):
                continue
            effect = "— | —"
            if after is not None:
                delta = after - worst if buy else worst - after
                if delta < 0:
                    continue
                effect = f"{after:.10g} | {delta / worst * 10_000:.2f}"
            rows.append(f"{prefix} {best:.10g} | {qty:.10g} | {worst:.10g} | {effect} |")
            legs.append((venue, worst, after))
        if len(legs) != 2 or legs[0][0] == legs[1][0]:
            continue
        signal = t.get("exit_signal")
        stop = signal.get("hard_stop_pct") if isinstance(signal, dict) else None
        limit = f"{-stop:.6f}" if finite_number(stop) and stop > 0 else "—"
        for i, (venue, _, after) in enumerate(legs):
            if after is None:
                continue
            exits = [leg[1] for leg in legs]
            exits[i] = after
            marks = [exit_stress_pct(t["entry_check"], k, short, exits) for k in ("vwap", "ioc")]
            if any(v is not None for v in marks):
                values = " | ".join("—" if v is None else f"{v:.6f}" for v in marks)
                stress.append(f"| {t['id']} | {venue} | {values} | {limit} |")
    if not rows:
        return []
    lines = ["", "### Выход без лучшего уровня стакана", "",
            "Расчёт по стаканам перед входом не означает исполнения. "
            "Сравниваем худшие цены на весь объём до и после снятия лучшего уровня. "
            "Ухудшение считаем от исходной худшей цены каждой биржи без повторного учёта комиссий. "
            "Прочерк означает, что цену на весь объём оценить не удалось.", "",
            "| № | Биржа | Выход | Лучшая цена | Монет по ней | Худшая цена | Без лучшего уровня | Ухудшение, б. п. |",
            "|---|---|---|---:|---:|---:|---:|---:|", *rows]
    if stress:
        lines += ["", "### Риск пары при снятии лучшей цены", "",
                  "Моделируем снятие лучшего уровня на одной бирже. Считаем закрытие всего объёма "
                  "по худшим ценам с четырьмя комиссиями без фандинга. Показываем меньший процент "
                  "от двух номиналов входа. При нехватке глубины сценарий пропускаем.", "",
                  "Снятие уровня не влияет на решение о входе. Граница стопа взята из сигнала выхода. "
                  "На исходных ценах для IOC проверяют саму границу, для VWAP нужен ещё запас на проскальзывание обеих сторон. "
                  "Его размер в записи входа не сохранён. Прочерк означает отсутствие данных.", "",
                  "| № | Биржа без лучшего уровня | Вход по VWAP, % | Вход по IOC, % | Граница стопа, % |",
                  "|---|---|---:|---:|---:|", *stress]
    return lines


def exit_stop_estimates(trades):
    rows = []
    for trade in trades:
        signal = trade.get("exit_signal", {})
        source = signal.get("source")
        if source not in ("L2", "L1"):
            continue
        reference = signal.get("worst_pct" if source == "L2" else "net_pct")
        stop, limit = signal.get("stop_pct"), signal.get("hard_stop_pct")
        if not finite_number(stop) or not finite_number(reference) or stop > reference or (stop < 0) != (reference < 0):
            continue
        setting = f"{limit:.5f}" if finite_number(limit) and limit >= 0 else "—"
        rows.append(f"| {trade['id']} | {source} | {reference:.5f} | {stop:.5f} | {setting} |")
    if not rows:
        return []
    return ["", "### Проверка стопа при выходе", "",
            "Бот оценивает результат с комиссиями без фандинга по худшим ценам на весь объём (L2) "
            "или по лучшим котировкам (L1). Он делит эту сумму на номинал входа каждой стороны "
            "и проверяет стоп по меньшему из двух процентов. Лимит убытка задан в настройках. "
            "В итог сделок входят только фактические исполнения и начисления.", "",
            "| № | Цены | От номинала A, % | Для проверки стопа, % | Лимит убытка, % |",
            "|---|---|---:|---:|---:|", *rows]


def exit_book_rejections(trades):
    by_venue = {
        "missing": "нет стакана",
        "exchange_age": "время обновления на бирже вне допуска",
        "receipt_age": "время получения стакана вне допуска",
        "invalid": "ошибка на первом уровне стакана",
        "depth": "не удалось оценить весь объём",
    }
    rows = []
    for t in trades:
        marks = t["exit_signal"]["exit_marks"]
        counts = marks.get("l2_rejections")
        if not isinstance(counts, dict):
            continue
        labels = {"skew": ("обе", "разница во времени получения больше 400 мс")}
        for leg in "ab":
            venue = t.get("exchange_" + leg)
            if isinstance(venue, str) and re.fullmatch(r"[a-z0-9]{1,16}", venue):
                labels.update({f"{key}_{leg}": (venue, text) for key, text in by_venue.items()})
                if leg == "a":  # The scanner re-reads A after pricing B.
                    labels["changed"] = (venue, "стакан изменился при повторной проверке")
        valid = {key: n for key in labels if type(n := counts.get(key)) is int and 0 < n < 2**64}
        polls = marks.get("l1_polls"), marks.get("missing_polls")
        if all(type(n) is int and n >= 0 for n in polls) and sum(valid.values()) > sum(polls):
            continue
        for key, count in valid.items():
            venue, label = labels[key]
            rows.append(f"| {t['id']} | {venue} | {label} | {count} |")
    if not rows:
        return []
    return ["", "### Почему не удалось оценить выход по стаканам", "",
            "За каждый опрос учтена только первая причина отказа. "
            "Одна и та же котировка могла попасть в несколько опросов.", "",
            "| № | Биржа | Причина | Опросов |", "|---|---|---|---:|", *rows]


def render(s, now, offline=False):
    live = s["ledger"]
    analysis = s["analysis"]
    counts = analysis["counts"]
    done = s["goal_met"]
    lines = ["# Арбитраж на Binance и KuCoin", "",
             f"Срез на {stamp(s['as_of_ms'])} по Киеву. Профиль `{s['profile_id']}` после сделки №{s['after_id']}.", ""]
    if offline or (not done and now - s["as_of_ms"] > 300_000):
        lines += ["> Обновление задерживается. Показаны последние доступные данные.", ""]
    lines += ["## Реальные сделки", "",
              f"Подтверждено {live['verified_count']}, прибыльных пар {live['wins']}, "
              f"убыточных сделок {live['losses']}, ожидают сверки {live['unresolved_count']}.",
              f"Суммарный результат сверенных сделок с комиссиями и фандингом **{live['net_usdt']:+.8f} USDT**.", "",
              ("Условие выполнено. Анализ этой серии завершён." if done else
               "Наблюдение продолжается до двух прибыльных пар и положительного итога всей серии без пропусков в учёте."),
              "Результат этой серии не доказывает устойчивость стратегии.", ""]
    if live["trades"]:
        lines += ["| № | Пара | Закрытие | Сверка | Чистыми, USDT |", "|---|---|---|---|---:|"]
        for t in live["trades"]:
            net = f"{t['net_usdt']:+.8f}" if t["verified"] else "—"
            lines.append(f"| {t['id']} | {t['pair']} | {t['close_reason'] or t['status']} "
                         f"| {t.get('issue', 'проверено')} | {net} |")
        def fmt(value, digits=8):
            return f"{value:.{digits}f}" if value is not None else "—"
        lines += ["", "### Из чего сложился результат", "",
                  "Суммы указаны в USDT. Цена выхода в момент решения может отличаться от цены исполнения. "
                  "Для старых операций без записи сигнала указан прочерк.", "",
                  "| № | Вход по Киеву | До закрытия, с | До затрат | Комиссии | Фандинг, расход | Сигнал | Оценка, % | По худшим ценам, % |",
                  "|---|---|---:|---:|---:|---:|---|---:|---:|"]
        for t in live["trades"]:
            signal = t.get("exit_signal", {})
            start, end = t["entry_time"], t["exit_time"]
            duration = (end - start) / 1000 if start and end else None
            costs = [t[k] if t["verified"] else None for k in ("gross_pnl", "commission_cost", "funding_cost")]
            lines.append(f"| {t['id']} | {stamp(start) if start else '—'} | {fmt(duration, 3)} | "
                         f"{fmt(costs[0])} | {fmt(costs[1])} | {fmt(costs[2])} | {signal.get('source', '—')} | "
                         f"{fmt(signal.get('net_pct'), 4)} | {fmt(signal.get('worst_pct'), 4)} |")
        lines += exit_stop_estimates(live["trades"])
        matched = [t for t in live["trades"] if t["verified"] and t.get("balanced")
                   and (t.get("opened_qty_a") or 0) > 0 and (t.get("entry_price_a") or 0) > 0]
        if matched:
            lines += ["", "### Покрыло ли сужение спреда расходы", "",
                      "В базисных пунктах от суммы входа на первой бирже. Один пункт равен 0,01%. "
                      "Положительное движение означает сужение в пользу пары, отрицательное — расширение. "
                      "Для безубыточности движение должно покрыть комиссии и фандинг по факту.", "",
                      "| № | Движение | Комиссии | Фандинг, расход | Чистыми |",
                      "|---|---:|---:|---:|---:|"]
            for t in matched:
                scale = 10_000 / (t["opened_qty_a"] * t["entry_price_a"])
                lines.append(f"| {t['id']} | {t['gross_pnl'] * scale:+.2f} | "
                             f"{t['commission_cost'] * scale:.2f} | {t['funding_cost'] * scale:.2f} | "
                             f"{t['net_usdt'] * scale:+.2f} |")
        gaps = [(t, values) for t in live["trades"] if (values := execution_spreads(t))]
        if gaps:
            lines += ["", "### Разница цен по исполнениям, USDT за монету", "",
                      "Показаны сверенные сделки с одинаковым объёмом на обеих биржах. "
                      "Спред на входе и выходе равен цене на бирже шорта минус цена на бирже лонга. "
                      "Цены взвешены по исполненному объёму. Уровень безубыточности равен спреду "
                      "входа за вычетом комиссий и расходов на фандинг на монету. "
                      "Полученный фандинг повышает этот уровень. Выход ниже него означает прибыль.", "",
                      "| № | Пара | Шорт / лонг | Монет | Вход | Выход | Выход в ноль |",
                      "|---|---|---|---:|---:|---:|---:|"]
            for t, (short, long, qty, entry, exit_gap, breakeven) in gaps:
                lines.append(f"| {t['id']} | {t['pair']} | {short} / {long} | {qty:.10g} | "
                             f"{entry:+.10g} | {exit_gap:+.10g} | {breakeven:+.10g} |")
            lines += execution_legs(gaps)
        checked = [t for t in live["trades"] if t["verified"] and t.get("entry_check")]
        if checked:
            lines += ["", "### Оценки перед отправкой ордеров", "",
                      "VWAP показывает средние цены входа на весь объём, IOC — предельные цены заявок. "
                      "Запас отражает превышение порога входа. Оценки выхода учитывают комиссии, исключают фандинг "
                      "и приведены к номиналу первой биржи (A). Для проверки стопа при входе берётся "
                      "меньшая из двух оценок по худшим ценам относительно номиналов A и B. "
                      "Прочерк означает, что оценка отсутствует. Прогноз выплаты указан отдельно. "
                      "В итог сделок входят только фактические исполнения и начисления.", "",
                      "| № | Вход | Возраст цен A / B, мс | Спред, % | Запас, п. п. | Выход по VWAP, % | "
                      "Выход по худшим уровням, % | Проверка стопа при входе, % | Зачёт фандинга, % |",
                      "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
            for t in checked:
                check = t["entry_check"]
                ages = " / ".join(str(check["quote_ms"] - ms) for ms in check["updated_ms"])
                for kind in ("vwap", "ioc"):
                    values = check[kind]
                    lines.append(f"| {t['id']} | {kind.upper()} | {ages} | {fmt(values['spread_pct'], 5)} | "
                                 f"{fmt(values['budget_pct'], 5)} | {fmt(values['net_pct'], 5)} | "
                                 f"{fmt(values['worst_pct'], 5)} | {fmt(values.get('worst_stop_pct'), 5)} | "
                                 f"{fmt(values['credit_pct'], 5)} |")
            lines += entry_exit_depth(checked)
        with_marks = [t for t in live["trades"] if t.get("exit_signal", {}).get("exit_marks")]
        if with_marks:
            lines += ["", "### Возможные выходы во время удержания", "",
                      "Оценки по стаканам на весь объём с учётом комиссий до первого закрытия. "
                      "Фандинг и фактическое исполнение здесь не учитываются. Лучшие оценки по средним "
                      "ценам и по предельным ценам могут относиться к разным моментам. "
                      "Серия объединяет подряд идущие оценки с одинаковыми ценами. "
                      "Пауза показывает самый долгий промежуток без оценки по глубине обеих бирж. "
                      "Время лучшей оценки отсчитывается от заявки на вход. "
                      "Частичная история возможна после перезапуска.", "",
                      "| № | Лучший VWAP, % | Лучший по лимитам, % | Худший по лимитам, % | "
                      "До лучшей оценки по лимитам, с | Серий цен | Пауза, мс | История |",
                      "|---|---:|---:|---:|---:|---:|---:|---|"]
            for t in with_marks:
                m = t["exit_signal"]["exit_marks"]
                best = m.get("best_limit_ms")
                elapsed = (best - t["entry_time"]) / 1000 if best and t["entry_time"] else None
                coverage = ("нет L2" if m.get("l2_polls") == 0 else
                            "частичная" if m.get("partial") else "с открытия" if m.get("partial") is False else "—")
                lines.append(f"| {t['id']} | {fmt(m.get('best_vwap_pct'), 4)} | "
                             f"{fmt(m.get('best_limit_pct'), 4)} | {fmt(m.get('worst_limit_pct'), 4)} | "
                             f"{fmt(elapsed, 3)} | {m.get('l2_price_runs', '—')} | "
                             f"{m.get('max_l2_gap_ms', '—')} | {coverage} |")
            lines += exit_book_rejections(with_marks)
        measured = [t for t in live["trades"] if t.get("observed_ms") and t["verified"]]
        if measured:
            lines += ["", "### Когда бот увидел исполненный объём", "",
                      "Время в миллисекундах от регистрации заявки до первой записи полного фактически "
                      "исполненного объёма. Для нескольких заявок указано максимальное измеренное время. "
                      "Сюда входят сеть, обработка и запись в журнал. Повторная сверка комиссии исключена.", "",
                      "| № | Биржа | Вход, мс | Выход, мс |", "|---|---|---:|---:|"]
            for t in measured:
                delays = t["observed_ms"]
                for leg in "ab":
                    lines.append(f"| {t['id']} | {t['exchange_' + leg]} | "
                                 f"{delays.get('entry_' + leg, '—')} | {delays.get('exit_' + leg, '—')} |")
    if s.get("book_capture_errors"):
        lines += ["", f"> Ошибок архивации стаканов — {s['book_capture_errors']}. "
                  "Для разбора отдельных сделок могут отсутствовать снимки."]
    discovery = analysis.get("discovery_l1")
    if discovery and (discovery["snapshots"] or discovery["errors"]):
        lines += ["", "## Первые цены на биржах", "",
                  f"Снимков сканера в выборке — {discovery['snapshots']}. "
                  f"Наблюдений в диапазоне спреда и оборота профиля — {discovery['rows']}. "
                  f"Ошибок чтения котировок — {discovery['errors']}.",
                  "Наблюдатель выборочно читает лучшие цены, включая пары на паузе или в карантине. "
                  "Здесь могут встречаться и пары без записанного стакана. "
                  "Выборка может пересекаться с проверкой на полном объёме."]
        if discovery["latest_ms"]:
            lines.append(f"Время последнего снимка сканера — {stamp(discovery['latest_ms'])} по Киеву.")
        if discovery["top"]:
            lines += ["", "В таблице до десяти направлений с наибольшим спредом. "
                      "Состояние истории относится к моменту максимума. Один сигнал может повторяться. "
                      "Эти данные не подтверждают готовность к входу, доступный объём и доход после комиссий.",
                      "", "| Пара | Продажа → покупка | Максимум, % | Резерв по истории, % | История | Наблюдений | Время по Киеву |",
                      "|---|---|---:|---:|---|---:|---|"]
            names = {"unverified": "EMA не подтверждена", "direction": "направление не подтверждено",
                     "invalid_range": "ошибка диапазона", "stable": "направление подтверждено"}
            for q in discovery["top"][:10]:
                label = names.get(q["reason"], "нет данных")
                reserve = (f"{q['structural_spread']:.4f}"
                           if q["reason"] in ("stable", "direction") else "—")
                lines.append(f"| {q['pair']} | {q['direction'].replace('>', ' → ')} | "
                             f"{q['spread']:.4f} | {reserve} | {label} | {q['count']} | "
                             f"{stamp_ms(q['recorded_ms'])} |")
    lines += ["", "## Проверка входов на записанных стаканах", "",
              ("Версия движка `" + analysis["build"][:12] + "`." if analysis.get("build")
               else "Ожидается первый снимок движка."),
              f"С {stamp(s['started_ms'])} наблюдатель обработал {counts.get('sampled', 0)} снимков. "
              f"Пропущено при чтении архива — {counts.get('skipped_overload', 0)}. "
              f"Ошибок наблюдателя — {s['data_errors']}.",
              "Пропуски до записи в архив учитываются отдельно в `shadow_dropped_batches_total` "
              "и `shadow_failed_batches_total` движка.",
              "Счётчики относятся к снимкам. Один сигнал может повторяться много раз. "
              "Причины получены при воспроизведении фильтров.", ""]
    if not s.get("profile") or not s["profile"]["enabled"]:
        lines += ["> Профиль отключён или недоступен.", ""]
    if not done and now - (s["shadow_last_ms"] or s["started_ms"]) > 300_000:
        lines += ["> Свежих снимков нет более пяти минут.", ""]
    if counts.get("batches", 0) > 1:
        lines += [f"По всем парам получено {counts['batches']} пакетов. "
                  f"Пауз между пакетами свыше 250 мс — {counts.get('batch_gaps_gt_250ms', 0)}, "
                  f"из них свыше 750 мс — {counts.get('batch_gaps_gt_750ms', 0)}. "
                  f"Самая длинная пауза — {counts['max_batch_gap_ms']} мс. "
                  "Это интервалы в записи всех пар. Отдельная пара может обновляться реже.", ""]
    if counts.get("l1/unstable"):
        lines += [f"Для {counts['l1/unstable']} обычных снимков в диапазоне цен и объёма профиля "
                  "устойчивость направления спреда по истории не подтверждена. "
                  "Та же запись может одновременно не пройти проверку стаканов.", ""]
        if any(k.startswith("history/") for k in counts):
            lines += [f"Базовую EMA подтвердить не удалось на {counts.get('history/unverified', 0)} снимках. "
                      f"На {counts.get('history/direction', 0)} EMA подтверждена, но направление "
                      "не прошло проверку за полное окно наблюдения. "
                      f"Некорректный диапазон значений обнаружен на {counts.get('history/invalid_range', 0)} снимках.", ""]
    reached = counts.get("l1/reached", 0)
    if "l1/below" in counts or reached:
        lines += [f"Из {counts.get('l1/below', 0) + reached} обычных снимков с устойчивой EMA "
                  f"и достаточным объёмом в окне входа оценочный порог на лучших ценах достигнут {reached} раз.",
                  "Расчёт использует доступные оценки комиссий до проверки свежести данных. "
                  "Для каждой пары ниже приведено наибольшее превышение порога или наименьшая нехватка.",
                  "", "| Пара | Лучшие цены, % | Порог, % | Разница, п. п. | Время по Киеву |",
                  "|---|---:|---:|---:|---|"]
        for p in analysis.get("nearest", []):
            lines.append(f"| {p['pair']} | {p['gross_pct']:.4f} | {p['hurdle_pct']:.4f} "
                         f"| {p['delta_pct']:+.4f} | {stamp(p['recorded_ms'])} |")
        lines.append("")
    if analysis.get("depth_examples"):
        lines += ["### Хватает ли монет по лучшим ценам", "",
                  "Только диагностика. Показано до шести направлений с подтверждённой EMA. "
                  "Для каждого выбран снимок с наибольшим превышением порога L1 "
                  "или наименьшей нехваткой в пределах 0,15 п. п. "
                  "Оба стакана запрошены и прошли проверку свежести. "
                  "Актуальность комиссий, фандинг и доступность входа на счёте здесь не проверяются.", "",
                  "Объёмы первого уровня указаны в монетах по стаканам в порядке продажи и покупки. "
                  "L1 взят из тикеров. Спред VWAP и немедленное закрытие рассчитаны по средним "
                  "ценам на штатном объёме. Выход учитывает четыре комиссии.", "",
                  "Последняя колонка показывает, какую часть лота покрывают оба стакана, пока "
                  "спред по последним уровням выше минимума профиля. Это верхняя оценка до округления "
                  "заявок, комиссий и проверки EMA. Прочерк означает отсутствие расчёта.", "",
                  "| Время по Киеву | Пара | Продажа → покупка | Первый уровень, монет | "
                  "Лот, монет | Средняя продажа / покупка, USDT | L1 / порог, % | Спред на лоте / порог, % | Выход, % | Покрыто, монет |",
                  "|---|---|---|---:|---:|---:|---:|---:|---:|---:|"]
        for p in analysis["depth_examples"][:6]:
            capacity = "—" if p.get("paired_capacity") is None else f"{p['paired_capacity']:g}"
            lines.append(f"| {stamp_ms(p['recorded_ms'])} | {p['pair']} | "
                         f"{p['direction'].replace('>', ' → ')} | "
                         f"{p['sell_quantity']:g} / {p['buy_quantity']:g} | {p['quantity']:g} | "
                         f"{p['sell_vwap']:.9g} / {p['buy_vwap']:.9g} | "
                         f"{p['l1_pct']:.4f} / {p['hurdle_pct']:.4f} | "
                         f"{p['gross_pct']:.4f} / {p['required_pct']:.4f} | {p['net_pct']:+.4f} | {capacity} |")
        lines.append("")
    if analysis.get("execution"):
        lines += ["### Что осталось от спреда на полном объёме", "",
                  "Лучший расчёт каждой пары после прохождения порога на лучших ценах. "
                  "Последняя колонка оценивает немедленное закрытие по худшим уровням с комиссиями. "
                  f"{ENTRY_STOP_NOTE} "
                  "Это оценка по стаканам до окончательной проверки комиссий и фандинга.", "",
                  "| Пара | Монет | Лучшие цены, % | На объёме, % | Нужно, % | Выход, % |",
                  "|---|---:|---:|---:|---:|---:|"]
        for p in analysis["execution"]:
            lines.append(f"| {p['pair']} | {p['quantity']:g} | {p['l1_pct']:.4f} | "
                         f"{p['gross_pct']:.4f} | {p['required_pct']:.4f} | {stop_estimate(p)} |")
        lines.append("")
    if reached:
        lines += ["Для снимков, достигших оценочного порога на лучших ценах, отдельно проверена глубина стаканов.", ""]
        for k, n in sorted(counts.items()):
            if k.startswith("l2/"):
                name = k.split("/", 1)[1]
                check = "расчёт по объёму прошёл" if name == "priced" else CHECKS.get(name, name)
                lines.append(f"- {check} — {n}")
        lines.append("")
    stops = stop_rejection_summary(analysis)
    lines += stops
    comparison = lot_comparison(analysis, s.get("profile") or {})
    lines += comparison
    reasons = [(k.split("/", 1)[1], n) for k, n in counts.items() if k.startswith("profile/")]
    if reasons:
        if stops or comparison:
            lines += ["### Проверка стандартного лота", ""]
        lines += profile_checks(reasons, counts)
    routes = analysis.get("profile_reasons")
    total = sum(n for _, n in reasons)
    if routes is None:
        # Older snapshots ranked both kinds together. A missing pair cannot
        # be inferred from aggregate profile counts or from a saved nomination.
        routes = [r for r in analysis.get("reasons", []) if not r["reason"].startswith("diagnostic_")]
        covered = sum(r["count"] for r in routes)
        if covered < total:
            lines += ["", "> В старом срезе сохранено до 16 самых частых результатов "
                      "вместе с диагностическими. Разбивка по парам доступна для "
                      f"{covered} из {total} обычных снимков. Общие счётчики приведены выше."]
    timed_routes = analysis.get("profile_routes")
    if timed_routes:
        lines += ["", "### Какие направления проверял наблюдатель", "",
                  "До 16 самых частых сочетаний пары, направления и результата проверки профиля. "
                  "Учитываются только обычные снимки в диапазоне спреда и оборота профиля. "
                  "В таблице указано время записи стаканов по Киеву с миллисекундами. "
                  "Между первым и последним снимком возможны перерывы.",
                  "Пик показывает наибольший спред по лучшим ценам сканера в этих записях "
                  "до вычета комиссий и проверки доступного объёма. "
                  "В разделе «Первые цены на биржах» время относится к отдельным публикациям сканера. "
                  "Время и величина пика в двух выборках могут различаться.",
                  "", "| Пара | Продажа → покупка | Условие профиля | Снимков | Первый | Последний | Пик, % | Время пика |",
                  "|---|---|---|---:|---|---|---:|---|"]
        for r in timed_routes[:16]:
            code = r["reason"]
            lines.append(f"| {r['pair']} | {r['direction'].replace('>', ' → ')} | "
                         f"{CHECKS.get(code, code)} | {r['count']} | {stamp_ms(r['first_ms'])} | "
                         f"{stamp_ms(r['last_ms'])} | {r['peak_spread_pct']:.4f} | {stamp_ms(r['peak_ms'])} |")
    elif routes:
        lines += ["", "### Какие пары проверял наблюдатель", "",
                  "До 16 самых частых сочетаний пары и результата проверки обычных снимков. "
                  "Повторные наблюдения за сохранёнными сигналами исключены.",
                  "", "| Пара | Условие профиля | Снимков |", "|---|---|---:|"]
        for r in routes:
            code = r["reason"]
            lines.append(f"| {r['pair']} | {CHECKS.get(code, code)} | {r['count']} |")
    rejected = {key.split("/", 1)[1]: n for key, n in counts.items() if key.startswith("invalid_book/")}
    if rejected:
        lines += ["", "### Почему не подошли стаканы", "",
                  "Здесь учтены только отклонения при проверке стаканов в ценовом окне профиля. "
                  "Снимок отражает список запросов до его обновления в текущем цикле. "
                  "Движок мог запросить стакан сразу после снимка. Наличие запроса не гарантирует "
                  "получения свежих цен.", "", "| Условие | Снимков |", "|---|---:|"]
        for code, name in (("binance", "Проверку не прошёл только Binance"),
                           ("kucoin", "Проверку не прошёл только KuCoin"),
                           ("both", "Проверку не прошли обе биржи"),
                           ("clock", "Разные типы отметок времени"),
                           ("not_requested", "В списке запросов отсутствовал хотя бы один из стаканов"),
                           ("unknown", "Статус подписки неизвестен")):
            if rejected.get(code):
                lines.append(f"| {name} | {rejected[code]} |")
    funding = [(k.split("/", 1)[1], n) for k, n in counts.items() if k.startswith("funding/")]
    if funding:
        lines += ["", f"Фандинг проверен на {sum(n for _, n in funding)} снимках с двумя расписаниями. "
                  f"Предварительно подходят {counts.get('funding/eligible', 0)}. "
                  "Прибыль от фандинга засчитывается только при сверке реальной сделки.",
                  "", "| Первое условие при проверке фандинга | Снимков |", "|---|---:|"]
        for reason, n in sorted(funding, key=lambda x: -x[1]):
            lines.append(f"| {CHECKS.get(reason, reason)} | {n} |")
    if analysis.get("funding_routes"):
        lines += ["", "### Какие пары проверены перед фандингом", "",
                  "До 12 направлений с подходящим временем и разницей ставок, начиная с последних "
                  "расчётов. Для каждой пары и выплаты выбран снимок с наибольшим запасом сверх "
                  "цели прибыли. Если проверка остановилась до расчёта запаса, показан снимок "
                  "с наибольшей разницей ставок. Причина отказа относится к выбранному снимку.",
                  "", "Выход учитывает четыре комиссии при немедленном закрытии обеих сторон. "
                  "Запас равен сумме этого результата и зачтённой части прогноза за вычетом цели прибыли. "
                  "Цены усреднены по объёму до проверки лимитных заявок. Расчёт не подтверждает "
                  "исполнение или выплату.", "",
                  "| Выплата по Киеву | Пара | Продажа → покупка | С расчётом / всего | Снимок по Киеву | "
                  "Ставки, разница в п. п. | Лот | Выход, % | Зачтено, % | Запас, п. п. | Результат проверки |",
                  "|---|---|---|---:|---|---:|---:|---:|---:|---:|---|"]
        for route in analysis["funding_routes"][:12]:
            code = route["reason"]
            costs = "— | — | — | —"
            if "budget_pct" in route:
                costs = (f"{route['qty']:.10g} | {route['unwind_pct']:+.6f} | "
                         f"{route['credit_pct']:+.6f} | {route['budget_pct']:+.6f}")
            lines.append(f"| {stamp(route['settlement_ms'])} | {route['pair']} | "
                         f"{route['direction'].replace('>', ' → ')} | {route['priced']} / {route['count']} | "
                         f"{stamp_ms(route['recorded_ms'])} | {route['edge_pct']:.6f} | {costs} | "
                         f"{CHECKS.get(code, code)} |")
    lines += ["", "## Виртуальные сделки", "",
              "Эти результаты не входят в реальные. Экспериментальные модели могут использовать "
              "оценочные комиссии и неполное расписание фандинга. Разрывы свыше 750 мс исключают оценку выхода.",
              "В шести вариантах сравниваются два допуска цены на сторону при пороге спреда 0,50% и "
              "отклонении от EMA 0,10 п. п. Во всех моделях лимиты входа и прибыльного выхода проверяются "
              "по первой новой цене каждой биржи за 250 мс. И время биржи, и время получения должны быть "
              "позже сигнала. Когда обновляется вторая биржа, обе цены должны одновременно покрывать "
              "весь объём. Если доступна только одна сторона, результат неизвестен.",
              "Модель сужения требует улучшения цены закрытия хотя бы на один шаг. Модель истории "
              "требует как минимум две доступные ранее цены выхода на весь объём с учётом комиссий "
              "за последние 10 минут. Проверки разных моделей могут относиться к одной возможности.",
              f"История позволила войти в {analysis.get('history_passed', 0)} случаях "
              f"из {analysis.get('history_checked', 0)} проверок."]
    closed = analysis.get("paper_closed", [])
    if any(row["outcome"] in ("L1_HARD_STOP", "L1_UNAVAILABLE") for row in closed):
        lines.append("Если стаканы не позволяют оценить выход на весь объём, модель проверяет стоп "
                     "по лучшим ценам обеих бирж. При пересечении стопа или нехватке данных для "
                     "этой проверки результат остаётся неизвестным. Сохранённая номинация не даёт "
                     "текущих цен.")
    if "min_lot" in analysis["paper_totals"] or any(row["lane"] == "min_lot" for row in closed):
        lines.append("В модели «Профиль с меньшим лотом» меняется только количество монет. "
                     "Все проверки профиля, включая глубину стаканов и расходы, сохраняются.")
    lines += ["", f"Открыто в модели {analysis['paper_open']}.", ""]
    for lane, results in analysis["paper_totals"].items():
        name = MODEL.get(lane, lane)
        lines += [f"- {name} — прибыльных {results['wins']}, убыточных {results['losses']}, "
                  f"без оценки {results['incomplete']} (из них одна доступная сторона "
                  f"{results.get('ONE_SIDED', 0) + results.get('EXIT_ONE_SIDED', 0)}, "
                  f"цены только по отдельности "
                  f"{results.get('ENTRY_NOT_JOINT', 0) + results.get('EXIT_NOT_JOINT', 0)}), "
                  f"итог оценённых {results['net_usdt']:+.8f} USDT."]
    if closed:
        if any(row.get("estimated_metadata") for row in closed[-24:]):
            lines += ["", "Пометка «оценочные данные» означает, что при подтверждении входа "
                      "хотя бы на одном снимке не хватало свежей комиссии или времени следующего расчёта."]
        lines += ["", "### Последние проверки в моделях", "",
                  "Время сигнала указано по Киеву. Длительность отсчитывается от сигнала до конца проверки. "
                  "VWAP показывает спред по средним ценам на весь объём, IOC — по округлённым лимитам входа. "
                  "Итог учитывает лимиты входа, худшие уровни выхода и комиссии. Прочерк означает, что данных нет.",
                  "", "| Сигнал | Пара | Модель | VWAP, % | IOC, % | Длительность, с | Исход | Чистыми, USDT |",
                  "|---|---|---|---:|---:|---:|---|---:|"]
        for row in reversed(closed[-24:]):
            net = row["net_usdt"]
            result = "—" if net is None else f"{net:+.8f}"
            duration = (row["end_ms"] - row["entry_ms"]) / 1000
            name = MODEL.get(row["lane"], row["lane"])
            if row.get("estimated_metadata"):
                name += " (оценочные данные)"
            reason = OUTCOME.get(row["outcome"], row["outcome"])
            # Older reports contain only the original VWAP in entry_gross_pct.
            vwap = row.get("entry_vwap_gross_pct", row["entry_gross_pct"])
            ioc = f"{row['entry_gross_pct']:.4f}" if "entry_vwap_gross_pct" in row else "—"
            lines.append(f"| {stamp(row['entry_ms'])} | {row['pair']} | {name} | "
                         f"{vwap:.4f} | {ioc} | {duration:.3f} | {reason} | {result} |")
    return "\n".join(lines) + "\n"


def notify(title, body):
    subprocess.run(["notify-send", "--app-name=cex-arb", "--urgency=critical", title, body],
                   check=True, timeout=10, capture_output=True)


def sync(out, after):
    status = out / "status.json"
    now = time.time_ns() // 1_000_000
    try:
        s = fetch(after)
        validate(s, after)
        text = render(s, now)
        save(status, json.dumps(s, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError, OverflowError):
        if status.exists():
            save(out / "report.md", render(json.loads(status.read_text()), now, offline=True))
        return False
    save(out / "report.md", text)
    book = s["ledger"]
    if s["goal_met"]:
        marker = out / "complete"
        title = "Арбитраж · серия закрылась в плюсе"
    elif book["wins"]:
        marker = out / "first-win"
        title = f"Арбитраж · прибыльная сделка №{book['first_win_id']}"
    else:
        return False
    if not marker.exists():
        body = (f"На {stamp(s['as_of_ms'])} по Киеву прибыльных пар {book['wins']}. "
                f"Итог по сверенным сделкам {book['net_usdt']:+.8f} USDT. "
                f"Ожидают сверки {book['unresolved_count']}.")
        try:
            notify(title, body)
        except (OSError, subprocess.SubprocessError):
            return False
        save(marker, str(s["as_of_ms"]) + "\n")
    return s["goal_met"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--after-id", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    while not (args.output / "complete").exists():
        if sync(args.output, args.after_id):
            return
        time.sleep(60)


if __name__ == "__main__":
    main()
