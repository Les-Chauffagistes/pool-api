import re


def from_string_to_number(value: str) -> int:
    if re.match("^\\d+$", value):
        return int(value)
    decimal_value = float(value[0:-1])
    suffix = value[-1].upper()
    match suffix:
        case "P":
            decimal_value *= 1e15
        case "T":
            decimal_value *= 1e12
        case "G":
            decimal_value *= 1e9
        case "M":
            decimal_value *= 1e6
        case "K":
            decimal_value *= 1e3
        case _:
            raise ValueError("Unknown suffix")

    return round(decimal_value)


def from_number_to_string(value: float) -> str:
    if value < 1e3:
        return str(int(value))

    units = "KMGTPE"
    index = -1
    while value >= 1e3 and index < len(units) - 1:
        value /= 1e3
        index += 1

    text = f"{value:.3g}"
    if float(text) >= 1e3 and index < len(units) - 1:
        text = f"{float(text) / 1e3:.3g}"
        index += 1
    return f"{text}{units[index]}"


def format_bitcoin_subversion(version: int) -> str:
    """Convertit la version encodée de Bitcoin Core (280100) en user agent (/Satoshi:28.1.0/)."""
    major, minor, patch = version // 10000, version // 100 % 100, version % 100
    return f"/Satoshi:{major}.{minor}.{patch}/"
