"""Polymarket US symbol prefix -> contract family. Derived from Daily Market Report descriptions."""
PREFIX_FAMILY = {
    "aec": ("sports", "moneyline"), "atc": ("sports", "team_to_win"), "asc": ("sports", "spread"),
    "tsc": ("sports", "total"), "astatc": ("sports", "player_prop"), "aadc": ("sports", "to_advance"),
    "aachc": ("sports", "exact_series"), "tec": ("sports_futures", "outright"), "ftsc": ("sports", "first_half_total"),
    "cpc": ("crypto", "price"), "cpceth": ("crypto", "price"), "cpcxrp": ("crypto", "price"),
    "tc": ("weather", "temperature"), "ewc": ("politics", "election"), "paccc": ("politics", "control"),
    "cpoc": ("politics", "outcome"), "cpic": ("economics", "cpi"),
    "crossd": ("combo", "multi_category"), "caoc": ("combo", "athletic"),
}
COMBO_PREFIXES = {"crossd", "caoc"}


def family(symbol: str) -> tuple[str, str]:
    p = symbol.split("-", 1)[0].lower()
    return PREFIX_FAMILY.get(p, ("other", p))
