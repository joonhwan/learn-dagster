"""ex02: 문자열 다루기와 dict."""


def parse_header(lines: list[str]) -> dict[str, str]:
    """"# KEY=VALUE" 모양의 줄만 골라 {KEY: VALUE} dict로 만든다. 앞뒤 공백은 지운다."""
    header: dict[str, str] = {}
    for line in lines:
        if line.startswith("# ") and "=" in line:
            key, value = line[2:].split("=", 1)
            header[key.strip()] = value.strip()
    return header
